"""Apache Beam DirectRunner unit tests for contract validation, DLQ and deduplication."""

from __future__ import annotations

import json
from pathlib import Path

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from ingestion.beam_pipeline.pipeline_batch import run as run_batch
from ingestion.beam_pipeline.pipeline_streaming import run as run_streaming
from ingestion.beam_pipeline.transforms import (
    DLQ_TAG,
    VALID_TAG,
    DeduplicateByEventId,
    ParsePubSubJsonDoFn,
    ValidateAgainstContractDoFn,
    load_contract_spec,
)

CONTRACTS_DIR = Path(__file__).resolve().parents[3] / "contracts"


def _sample_valid_event(event_id: str = "EVT_001") -> dict:
    return {
        "event_id": event_id,
        "transaction_id": f"TX_{event_id}",
        "order_id": f"ORD_{event_id}",
        "merchant_id": "MERCHANT_MEGA_001",
        "acquirer_id": "ACQ_STONE",
        "product_type": "PIX",
        "installments": 1,
        "gross_amount": 150.0,
        "mdr_rate_applied": 0.009,
        "mdr_fee_amount": 1.35,
        "net_amount": 148.65,
        "currency": "BRL",
        "gateway_status": "APPROVED",
        "customer_document_hash": "HASH_001",
        "card_pan_masked": None,
        "transaction_ts": "2026-12-03T10:00:00Z",
        "transaction_date": "2026-12-03",
        "ingestion_date": "2026-12-03",
    }


def test_validate_against_contract_splits_valid_and_dlq() -> None:
    contract = load_contract_spec(str(CONTRACTS_DIR / "gateway_events.yaml"))
    bad_amount = dict(_sample_valid_event("EVT_BAD_AMT"), gross_amount=-5.0)
    bad_prod = dict(_sample_valid_event("EVT_BAD_PROD"), product_type="CRYPTO_INVALID")
    bad_date = dict(_sample_valid_event("EVT_BAD_DATE"), transaction_date="2027-01-15")

    with TestPipeline() as p:
        outputs = (
            p
            | beam.Create([_sample_valid_event("EVT_OK"), bad_amount, bad_prod, bad_date])
            | beam.ParDo(
                ValidateAgainstContractDoFn(contract=contract, reference_date="2026-12-03")
            ).with_outputs(VALID_TAG, DLQ_TAG)
        )

        valid_ids = outputs[VALID_TAG] | "ValidIds" >> beam.Map(lambda r: r["event_id"])
        dlq_reasons = outputs[DLQ_TAG] | "DlqReasons" >> beam.Map(lambda r: r["rejection_reason"])

        assert_that(valid_ids, equal_to(["EVT_OK"]), label="AssertValid")
        assert_that(
            dlq_reasons,
            equal_to(
                [
                    "NEGATIVE_OR_ZERO_AMOUNT:gross_amount",
                    "INVALID_DOMAIN_VALUE:product_type",
                    "FUTURE_DATE_VIOLATION:transaction_date",
                ]
            ),
            label="AssertDlq",
        )


def test_parse_json_and_deduplicate_by_event_id() -> None:
    evt1 = _sample_valid_event("EVT_DUP_1")
    evt2 = _sample_valid_event("EVT_UNIQ_2")
    raw_msgs = [
        json.dumps(evt1).encode("utf-8"),
        json.dumps(evt1).encode("utf-8"),  # duplicate within same FixedWindow
        json.dumps(evt2).encode("utf-8"),
        b"{invalid_json",
    ]

    with TestPipeline() as p:
        parsed = (
            p
            | beam.Create(raw_msgs)
            | beam.ParDo(ParsePubSubJsonDoFn()).with_outputs(VALID_TAG, DLQ_TAG)
        )
        deduped_ids = (
            parsed[VALID_TAG]
            | DeduplicateByEventId(window_seconds=60)
            | "GetEventIds" >> beam.Map(lambda r: r["event_id"])
        )
        malformed_reasons = parsed[DLQ_TAG] | "GetErr" >> beam.Map(lambda r: r["rejection_reason"])

        assert_that(deduped_ids, equal_to(["EVT_DUP_1", "EVT_UNIQ_2"]), label="AssertDedup")
        assert_that(
            malformed_reasons,
            equal_to(["MALFORMED_JSON:JSONDecodeError"]),
            label="AssertMalformed",
        )


def test_batch_and_streaming_smoke_test_mode() -> None:
    contract = str(CONTRACTS_DIR / "gateway_events.yaml")
    run_batch(["--runner=DirectRunner", f"--contract_path={contract}", "--test_mode=True"])
    run_streaming(["--runner=DirectRunner", f"--contract_path={contract}", "--test_mode=True"])
