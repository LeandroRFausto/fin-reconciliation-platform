"""Vectorized Data Contract validator built on Polars and Pydantic."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import yaml
from pydantic import BaseModel, Field


class ColumnRule(BaseModel):
    """Schema and domain rule for a single contract column."""

    name: str
    type: str
    nullable: bool = True
    allowed_values: list[Any] | None = None
    min: float | None = None
    max: float | None = None
    no_future_dates: bool = False
    pii: str | None = None


class DataContract(BaseModel):
    """Declarative YAML data contract definition."""

    name: str
    version: str
    owner: str
    description: str = ""
    sla_freshness_minutes: int = 60
    pii_columns: list[str] = Field(default_factory=list)
    columns: list[ColumnRule]


class ValidationReport(BaseModel):
    """Structured contract validation summary."""

    contract_name: str
    contract_version: str
    total_rows: int
    valid_rows: int
    invalid_rows: int
    invalid_rate_pct: float
    missing_columns: list[str] = Field(default_factory=list)
    rejection_breakdown: dict[str, int] = Field(default_factory=dict)
    passed: bool


def load_contract(path: Path) -> DataContract:
    """Load and parse a YAML data contract file."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return DataContract.model_validate(raw)


def _column_violation_exprs(
    contract: DataContract, present_cols: set[str], ref_date: date
) -> list[tuple[pl.Expr, str]]:
    """Build vectorized (condition, rejection_reason) expressions for all present columns."""
    checks: list[tuple[pl.Expr, str]] = []
    for col_rule in contract.columns:
        if col_rule.name not in present_cols:
            continue

        col_expr = pl.col(col_rule.name)
        if not col_rule.nullable:
            checks.append((col_expr.is_null(), f"NULL_REQUIRED_FIELD:{col_rule.name}"))

        if col_rule.allowed_values is not None:
            checks.append(
                (
                    col_expr.is_not_null() & ~col_expr.is_in(col_rule.allowed_values),
                    f"INVALID_DOMAIN_VALUE:{col_rule.name}",
                )
            )

        if col_rule.min is not None:
            reason_code = (
                "NEGATIVE_OR_ZERO_AMOUNT"
                if col_rule.min > 0 and "amount" in col_rule.name
                else "OUT_OF_RANGE_VALUE"
            )
            checks.append(
                (
                    col_expr.is_not_null() & (col_expr < col_rule.min),
                    f"{reason_code}:{col_rule.name}",
                )
            )

        if col_rule.max is not None:
            checks.append(
                (
                    col_expr.is_not_null() & (col_expr > col_rule.max),
                    f"OUT_OF_RANGE_VALUE:{col_rule.name}",
                )
            )

        if col_rule.no_future_dates:
            date_expr = col_expr.cast(pl.Date, strict=False)
            checks.append(
                (
                    col_expr.is_not_null() & (date_expr > pl.lit(ref_date)),
                    f"FUTURE_DATE_VIOLATION:{col_rule.name}",
                )
            )

    return checks


def validate_dataframe(
    df: pl.DataFrame,
    contract: DataContract,
    reference_date: date | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame, ValidationReport]:
    """Validate a Polars DataFrame against a DataContract using vectorized expressions.

    Returns (valid_df, invalid_df_with_rejection_reason, ValidationReport).
    """
    ref_date = reference_date or date.today()
    present_cols = set(df.columns)
    expected_cols = [c.name for c in contract.columns]
    missing_cols = [name for name in expected_cols if name not in present_cols]

    total_rows = df.height
    if missing_cols:
        reason = f"MISSING_REQUIRED_COLUMN:{','.join(missing_cols)}"
        invalid_df = df.with_columns(pl.lit(reason).alias("rejection_reason"))
        valid_df = df.clear()
        report = ValidationReport(
            contract_name=contract.name,
            contract_version=contract.version,
            total_rows=total_rows,
            valid_rows=0,
            invalid_rows=total_rows,
            invalid_rate_pct=100.0 if total_rows > 0 else 0.0,
            missing_columns=missing_cols,
            rejection_breakdown={reason: total_rows} if total_rows > 0 else {},
            passed=False,
        )
        return valid_df, invalid_df, report

    checks = _column_violation_exprs(contract, present_cols, ref_date)
    if not checks or total_rows == 0:
        valid_df = df
        invalid_df = df.clear().with_columns(pl.lit(None, dtype=pl.Utf8).alias("rejection_reason"))
        report = ValidationReport(
            contract_name=contract.name,
            contract_version=contract.version,
            total_rows=total_rows,
            valid_rows=total_rows,
            invalid_rows=0,
            invalid_rate_pct=0.0,
            passed=True,
        )
        return valid_df, invalid_df, report

    # Build a single vectorized chained when/then expression for the primary rejection reason
    reason_expr: pl.Expr | None = None
    for cond, label in checks:
        if reason_expr is None:
            reason_expr = pl.when(cond).then(pl.lit(label))
        else:
            reason_expr = reason_expr.when(cond).then(pl.lit(label))
    assert reason_expr is not None
    reason_expr = reason_expr.otherwise(pl.lit(None, dtype=pl.Utf8)).alias("rejection_reason")

    annotated = df.with_columns(reason_expr)
    invalid_df = annotated.filter(pl.col("rejection_reason").is_not_null())
    valid_df = annotated.filter(pl.col("rejection_reason").is_null()).drop("rejection_reason")

    invalid_rows = invalid_df.height
    valid_rows = valid_df.height
    breakdown: dict[str, int] = {}
    if invalid_rows > 0:
        counts = invalid_df.group_by("rejection_reason").len().sort("len", descending=True)
        breakdown = {row["rejection_reason"]: int(row["len"]) for row in counts.to_dicts()}

    report = ValidationReport(
        contract_name=contract.name,
        contract_version=contract.version,
        total_rows=total_rows,
        valid_rows=valid_rows,
        invalid_rows=invalid_rows,
        invalid_rate_pct=round((invalid_rows / total_rows) * 100.0, 4) if total_rows else 0.0,
        missing_columns=[],
        rejection_breakdown=breakdown,
        passed=invalid_rows == 0,
    )
    return valid_df, invalid_df, report


def validate_parquet_path(
    input_path: Path,
    contract_path: Path,
    reference_date: date | None = None,
) -> ValidationReport:
    """Validate a single Parquet file or directory of Parquet files against a contract."""
    contract = load_contract(contract_path)
    if input_path.is_dir():
        parquet_files = sorted(input_path.glob("*.parquet"))
        if not parquet_files:
            raise FileNotFoundError(f"No .parquet files found in directory: {input_path}")
    else:
        parquet_files = [input_path]

    total_rows = 0
    valid_rows = 0
    invalid_rows = 0
    missing_cols: set[str] = set()
    breakdown: dict[str, int] = {}

    for pq_file in parquet_files:
        df = pl.read_parquet(pq_file)
        _, _, part_report = validate_dataframe(df, contract, reference_date=reference_date)
        total_rows += part_report.total_rows
        valid_rows += part_report.valid_rows
        invalid_rows += part_report.invalid_rows
        missing_cols.update(part_report.missing_columns)
        for reason, count in part_report.rejection_breakdown.items():
            breakdown[reason] = breakdown.get(reason, 0) + count

    return ValidationReport(
        contract_name=contract.name,
        contract_version=contract.version,
        total_rows=total_rows,
        valid_rows=valid_rows,
        invalid_rows=invalid_rows,
        invalid_rate_pct=round((invalid_rows / total_rows) * 100.0, 4) if total_rows else 0.0,
        missing_columns=sorted(missing_cols),
        rejection_breakdown=dict(sorted(breakdown.items(), key=lambda item: item[1], reverse=True)),
        passed=invalid_rows == 0 and len(missing_cols) == 0,
    )


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for validating Parquet datasets against YAML contracts."""
    parser = argparse.ArgumentParser(description="Validate Parquet files against a YAML contract.")
    parser.add_argument("--contract", type=Path, required=True, help="Path to YAML contract")
    parser.add_argument("--input", type=Path, required=True, help="Parquet file or directory")
    parser.add_argument(
        "--reference-date",
        type=date.fromisoformat,
        default=None,
        help="Reference date (YYYY-MM-DD) for future-date validation",
    )
    parser.add_argument(
        "--fail-on-invalid",
        action="store_true",
        help="Exit non-zero if any invalid row or missing column is found",
    )
    args = parser.parse_args(argv)

    report = validate_parquet_path(
        input_path=args.input,
        contract_path=args.contract,
        reference_date=args.reference_date,
    )
    print(json.dumps(report.model_dump(), indent=2))
    if args.fail_on_invalid and not report.passed:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
