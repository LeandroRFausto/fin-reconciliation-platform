"""Unit tests for the vectorized YAML Data Contract validator."""

from datetime import date
from pathlib import Path

import polars as pl

from contracts.validator import load_contract, validate_dataframe, validate_parquet_path

CONTRACTS_DIR = Path(__file__).resolve().parents[1]
REF_DATE = date(2026, 12, 3)


def _valid_gateway_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "event_id": ["evt_1", "evt_2"],
            "transaction_id": ["tx_1", "tx_2"],
            "order_id": ["ord_1", "ord_2"],
            "merchant_id": ["MERCHANT_MEGA_001", "MERCHANT_0002"],
            "acquirer_id": ["ACQ_STONE", "ACQ_CIELO"],
            "product_type": ["PIX", "CREDITO_AVISTA"],
            "installments": pl.Series([1, 1], dtype=pl.Int32),
            "gross_amount": [100.0, 250.5],
            "mdr_rate_applied": [0.009, 0.025],
            "mdr_fee_amount": [0.9, 6.26],
            "net_amount": [99.1, 244.24],
            "currency": ["BRL", "BRL"],
            "gateway_status": ["APPROVED", "APPROVED"],
            "customer_document_hash": ["hash_a", "hash_b"],
            "card_pan_masked": [None, "411111******1111"],
            "transaction_ts": ["2026-12-03T10:00:00Z", "2026-12-03T11:00:00Z"],
            "transaction_date": [date(2026, 12, 3), date(2026, 12, 2)],
            "ingestion_date": [REF_DATE, REF_DATE],
        }
    )


def test_gateway_contract_happy_path() -> None:
    contract = load_contract(CONTRACTS_DIR / "gateway_events.yaml")
    valid_df, invalid_df, report = validate_dataframe(
        _valid_gateway_df(), contract, reference_date=REF_DATE
    )
    assert report.passed is True
    assert report.valid_rows == 2
    assert report.invalid_rows == 0
    assert valid_df.height == 2
    assert invalid_df.height == 0


def test_gateway_contract_missing_required_column() -> None:
    contract = load_contract(CONTRACTS_DIR / "gateway_events.yaml")
    df = _valid_gateway_df().drop("gross_amount")
    valid_df, invalid_df, report = validate_dataframe(df, contract, reference_date=REF_DATE)
    assert report.passed is False
    assert report.missing_columns == ["gross_amount"]
    assert valid_df.height == 0
    assert invalid_df.height == 2
    assert "MISSING_REQUIRED_COLUMN:gross_amount" in invalid_df["rejection_reason"][0]


def test_gateway_contract_detects_null_negative_domain_and_future_date() -> None:
    contract = load_contract(CONTRACTS_DIR / "gateway_events.yaml")
    base = _valid_gateway_df()
    bad_rows = pl.DataFrame(
        {
            "event_id": ["evt_null", "evt_neg", "evt_prod", "evt_future"],
            "transaction_id": [None, "tx_neg", "tx_prod", "tx_future"],
            "order_id": ["ord_a", "ord_b", "ord_c", "ord_d"],
            "merchant_id": ["M1", "M1", "M1", "M1"],
            "acquirer_id": ["ACQ_STONE"] * 4,
            "product_type": ["PIX", "PIX", "CRYPTO_INVALID", "DEBITO"],
            "installments": pl.Series([1, 1, 1, 1], dtype=pl.Int32),
            "gross_amount": [50.0, -10.0, 20.0, 30.0],
            "mdr_rate_applied": [0.01, 0.01, 0.01, 0.01],
            "mdr_fee_amount": [0.5, 0.0, 0.2, 0.3],
            "net_amount": [49.5, 0.0, 19.8, 29.7],
            "currency": ["BRL"] * 4,
            "gateway_status": ["APPROVED"] * 4,
            "customer_document_hash": ["h1", "h2", "h3", "h4"],
            "card_pan_masked": [None, None, None, None],
            "transaction_ts": ["2026-12-03T12:00:00Z"] * 4,
            "transaction_date": [
                date(2026, 12, 3),
                date(2026, 12, 3),
                date(2026, 12, 3),
                date(2027, 1, 15),
            ],
            "ingestion_date": [REF_DATE] * 4,
        }
    )
    combined = pl.concat([base, bad_rows])
    valid_df, invalid_df, report = validate_dataframe(combined, contract, reference_date=REF_DATE)

    assert report.passed is False
    assert report.valid_rows == 2
    assert report.invalid_rows == 4
    assert valid_df.height == 2
    reasons = set(invalid_df["rejection_reason"].to_list())
    assert "NULL_REQUIRED_FIELD:transaction_id" in reasons
    assert "NEGATIVE_OR_ZERO_AMOUNT:gross_amount" in reasons
    assert "INVALID_DOMAIN_VALUE:product_type" in reasons
    assert "FUTURE_DATE_VIOLATION:transaction_date" in reasons


def test_validate_parquet_directory(tmp_path: Path) -> None:
    df = _valid_gateway_df()
    df.write_parquet(tmp_path / "part-000.parquet")
    df.write_parquet(tmp_path / "part-001.parquet")

    report = validate_parquet_path(
        input_path=tmp_path,
        contract_path=CONTRACTS_DIR / "gateway_events.yaml",
        reference_date=REF_DATE,
    )
    assert report.passed is True
    assert report.total_rows == 4
    assert report.valid_rows == 4
