"""Unit tests for the synthetic financial dataset generator."""

from datetime import date
from pathlib import Path

import polars as pl

from contracts.validator import validate_parquet_path
from data_generator.generate_transactions import PRODUCTS, generate_dataset

CONTRACTS_DIR = Path(__file__).resolve().parents[2] / "contracts"
INGESTION_DATE = date(2026, 12, 3)


def test_generator_creates_skew_anomalies_and_valid_contracts(tmp_path: Path) -> None:
    summary = generate_dataset(
        num_transactions=20_000,
        output_dir=tmp_path,
        ingestion_date=INGESTION_DATE,
        seed=42,
        num_parts=2,
    )

    part_tag = f"ingestion_date={INGESTION_DATE.isoformat()}"
    gw_df = pl.read_parquet(tmp_path / "gateway_events" / part_tag / "*.parquet")
    stl_df = pl.read_parquet(tmp_path / "bank_settlement" / part_tag / "*.parquet")
    erp_df = pl.read_parquet(tmp_path / "erp_orders" / part_tag / "*.parquet")
    merch_df = pl.read_parquet(tmp_path / "merchants_raw" / part_tag / "*.parquet")
    mdr_df = pl.read_parquet(tmp_path / "taxas_mdr" / part_tag / "*.parquet")

    # 1. All 5 products present in valid rows
    assert set(erp_df["product_type"].unique().to_list()) == set(PRODUCTS)

    # 2. 60% skew on MERCHANT_MEGA_001
    mega_ratio = erp_df.filter(pl.col("merchant_id") == "MERCHANT_MEGA_001").height / erp_df.height
    assert 0.58 <= mega_ratio <= 0.62

    # 3. Cross-month dates (Nov/2026 and Dec/2026)
    months = set(erp_df["order_date"].dt.month().unique().to_list())
    assert months == {11, 12}

    # 4. Reference tables: PF/PJ duplicates & SCD2 rate versions
    assert set(merch_df["person_type"].unique().to_list()) == {"PF", "PJ"}
    assert merch_df.filter(pl.col("merchant_id").str.ends_with("_OLD")).height > 0
    assert mdr_df["effective_from"].n_unique() == 2

    # 5. Anomaly counts present
    counts = summary["counts"]
    assert counts["duplicate_webhooks"] > 0
    assert counts["corrupted_dlq_rows"] > 0
    assert counts["chargeback_orphans"] > 0
    assert counts["gateway_orphans"] > 0
    assert counts["late_arrivals"] > 0
    assert counts["mdr_divergences"] > 0
    assert stl_df.height < erp_df.height

    # 6. Contract validation
    stl_report = validate_parquet_path(
        tmp_path / "bank_settlement" / part_tag,
        CONTRACTS_DIR / "bank_settlement.yaml",
        reference_date=INGESTION_DATE,
    )
    erp_report = validate_parquet_path(
        tmp_path / "erp_orders" / part_tag,
        CONTRACTS_DIR / "erp_orders.yaml",
        reference_date=INGESTION_DATE,
    )
    gw_report = validate_parquet_path(
        tmp_path / "gateway_events" / part_tag,
        CONTRACTS_DIR / "gateway_events.yaml",
        reference_date=INGESTION_DATE,
    )
    bad_report = validate_parquet_path(
        tmp_path / "corrupted_sample_test" / "gateway_events_bad.parquet",
        CONTRACTS_DIR / "gateway_events.yaml",
        reference_date=INGESTION_DATE,
    )

    assert stl_report.passed is True
    assert erp_report.passed is True
    assert gw_report.passed is False
    assert 0.1 <= gw_report.invalid_rate_pct <= 0.35
    assert gw_report.valid_rows + gw_report.invalid_rows == gw_df.height
    assert bad_report.passed is False
    assert bad_report.invalid_rows == 1000
