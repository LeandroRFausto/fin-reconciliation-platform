"""Cloud Run Function (2nd gen, OIDC) for event-driven GCS Data Contract validation."""

from __future__ import annotations

import io
import os
from datetime import UTC, date, datetime
from typing import Any

import functions_framework
import pyarrow.parquet as pq
import yaml
from flask import Request
from google.cloud import storage

DEFAULT_ARTIFACTS_BUCKET = os.environ.get(
    "CONTRACTS_BUCKET", "fin-recon-leandro-dev-artifacts"
)


def validate_table_against_contract(
    table, contract: dict[str, Any], reference_date: date
) -> dict[str, Any]:
    """Validate a PyArrow Table against a YAML Data Contract and return a structured verdict."""
    present_cols = set(table.column_names)
    expected_cols = [c["name"] for c in contract["columns"]]
    missing_cols = [c for c in expected_cols if c not in present_cols]
    total_rows = table.num_rows

    if missing_cols:
        reason = f"MISSING_REQUIRED_COLUMN:{','.join(missing_cols)}"
        return {
            "status": "FAILED",
            "passed": False,
            "contract_name": contract["name"],
            "contract_version": contract["version"],
            "total_rows": total_rows,
            "valid_rows": 0,
            "invalid_rows": total_rows,
            "invalid_rate_pct": 100.0 if total_rows else 0.0,
            "missing_columns": missing_cols,
            "rejection_breakdown": {reason: total_rows} if total_rows else {},
            "validated_at": datetime.now(UTC).isoformat(),
        }

    # Check schema & domain violations column-by-column using PyArrow / Python sets
    row_reasons: list[str | None] = [None] * total_rows
    for col_spec in contract["columns"]:
        name = col_spec["name"]
        values = table.column(name).to_pylist()
        nullable = col_spec.get("nullable", True)
        allowed = set(col_spec["allowed_values"]) if col_spec.get("allowed_values") else None
        min_val = col_spec.get("min")
        max_val = col_spec.get("max")
        no_future = col_spec.get("no_future_dates", False)

        for idx, val in enumerate(values):
            if row_reasons[idx] is not None:
                continue
            if not nullable and val is None:
                row_reasons[idx] = f"NULL_REQUIRED_FIELD:{name}"
            elif val is None:
                continue
            elif allowed is not None and val not in allowed:
                row_reasons[idx] = f"INVALID_DOMAIN_VALUE:{name}"
            elif min_val is not None and float(val) < float(min_val):
                code = (
                    "NEGATIVE_OR_ZERO_AMOUNT"
                    if float(min_val) > 0 and "amount" in name
                    else "OUT_OF_RANGE_VALUE"
                )
                row_reasons[idx] = f"{code}:{name}"
            elif max_val is not None and float(val) > float(max_val):
                row_reasons[idx] = f"OUT_OF_RANGE_VALUE:{name}"
            elif no_future:
                parsed = val if isinstance(val, date) else date.fromisoformat(str(val)[:10])
                if parsed > reference_date:
                    row_reasons[idx] = f"FUTURE_DATE_VIOLATION:{name}"

    breakdown: dict[str, int] = {}
    invalid_rows = 0
    for reason in row_reasons:
        if reason is not None:
            invalid_rows += 1
            breakdown[reason] = breakdown.get(reason, 0) + 1

    valid_rows = total_rows - invalid_rows
    passed = invalid_rows == 0
    return {
        "status": "PASSED" if passed else "FAILED",
        "passed": passed,
        "contract_name": contract["name"],
        "contract_version": contract["version"],
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "invalid_rows": invalid_rows,
        "invalid_rate_pct": round((invalid_rows / total_rows) * 100.0, 4) if total_rows else 0.0,
        "missing_columns": [],
        "rejection_breakdown": breakdown,
        "validated_at": datetime.now(UTC).isoformat(),
    }


def _infer_contract_name(object_name: str) -> str:
    prefix = object_name.strip("/").split("/")[0]
    if prefix in ("gateway_events", "bank_settlement", "erp_orders"):
        return prefix
    raise ValueError(f"Cannot infer contract name from object path: {object_name}")


@functions_framework.http
def validate_gcs_file(request: Request):
    """HTTP entrypoint invoked via OIDC by Cloud Workflows / Eventarc."""
    payload = request.get_json(silent=True) or {}
    bucket_name = payload.get("bucket")
    object_name = payload.get("object_name")
    if not bucket_name or not object_name:
        return (
            {"error": "Missing required JSON fields: 'bucket' and 'object_name'"},
            400,
        )

    try:
        contract_name = payload.get("contract_name") or _infer_contract_name(object_name)
        ref_str = payload.get("reference_date") or date.today().isoformat()
        ref_date = date.fromisoformat(ref_str)
    except ValueError as exc:
        return ({"error": str(exc)}, 400)

    contracts_bucket = payload.get("contracts_bucket") or DEFAULT_ARTIFACTS_BUCKET
    client = storage.Client()

    contract_blob = client.bucket(contracts_bucket).blob(f"contracts/{contract_name}.yaml")
    contract_spec = yaml.safe_load(contract_blob.download_as_text(encoding="utf-8"))

    data_blob = client.bucket(bucket_name).blob(object_name)
    raw_bytes = data_blob.download_as_bytes()
    table = pq.read_table(io.BytesIO(raw_bytes))

    verdict = validate_table_against_contract(table, contract_spec, reference_date=ref_date)
    verdict["gcs_uri"] = f"gs://{bucket_name}/{object_name}"
    return (verdict, 200)
