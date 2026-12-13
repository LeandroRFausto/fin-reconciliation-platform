"""Unit tests for the OIDC Cloud Run Function contract validator."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow as pa
import yaml

from ingestion.validator_function.main import (
    _infer_contract_name,
    validate_table_against_contract,
)

CONTRACTS_DIR = Path(__file__).resolve().parents[3] / "contracts"


def test_infer_contract_name() -> None:
    erp_path = "erp_orders/ingestion_date=2026-12-03/part-000.parquet"
    assert _infer_contract_name(erp_path) == "erp_orders"
    assert (
        _infer_contract_name("gateway_events/ingestion_date=2026-12-03/part-000.parquet")
        == "gateway_events"
    )


def test_validate_table_valid_and_invalid_rows() -> None:
    contract = yaml.safe_load((CONTRACTS_DIR / "erp_orders.yaml").read_text(encoding="utf-8"))
    table = pa.table(
        {
            "order_id": ["ORD_1", "ORD_2", "ORD_3"],
            "transaction_id": ["TX_1", "TX_2", "TX_3"],
            "merchant_id": ["MERCHANT_MEGA_001", "MERCHANT_0002", "MERCHANT_0003"],
            "product_type": ["PIX", "CRYPTO_INVALID", "DEBITO"],
            "expected_gross_amount": [100.0, 200.0, -5.0],
            "order_status": ["CONFIRMED", "CONFIRMED", "CONFIRMED"],
            "order_date": [date(2026, 12, 3), date(2026, 12, 3), date(2026, 12, 3)],
            "ingestion_date": [date(2026, 12, 3), date(2026, 12, 3), date(2026, 12, 3)],
        }
    )

    result = validate_table_against_contract(table, contract, reference_date=date(2026, 12, 3))
    assert result["status"] == "FAILED"
    assert result["passed"] is False
    assert result["total_rows"] == 3
    assert result["valid_rows"] == 1
    assert result["invalid_rows"] == 2
    assert result["rejection_breakdown"] == {
        "INVALID_DOMAIN_VALUE:product_type": 1,
        "NEGATIVE_OR_ZERO_AMOUNT:expected_gross_amount": 1,
    }
