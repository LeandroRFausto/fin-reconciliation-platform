"""Contract-driven Apache Beam Streaming Pipeline (Pub/Sub -> FixedWindows Dedup -> BQ + DLQ)."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

import apache_beam as beam
from apache_beam.io import ReadFromPubSub, WriteToBigQuery, WriteToPubSub
from apache_beam.options.pipeline_options import (
    GoogleCloudOptions,
    PipelineOptions,
    StandardOptions,
)

from ingestion.beam_pipeline.transforms import (
    DLQ_TAG,
    VALID_TAG,
    DeduplicateByEventId,
    ParsePubSubJsonDoFn,
    ReconciliationIngestionOptions,
    RecordFirestoreRunStateDoFn,
    ValidateAgainstContractDoFn,
    load_contract_spec,
)

LOGGER = logging.getLogger(__name__)


def _sample_stream_messages() -> list[bytes]:
    valid_event = {
        "event_id": "EVT_STR_001",
        "transaction_id": "TX_STR_001",
        "order_id": "ORD_STR_001",
        "merchant_id": "MERCHANT_MEGA_001",
        "acquirer_id": "ACQ_STONE",
        "product_type": "PIX",
        "installments": 1,
        "gross_amount": 85.00,
        "mdr_rate_applied": 0.009,
        "mdr_fee_amount": 0.77,
        "net_amount": 84.23,
        "currency": "BRL",
        "gateway_status": "APPROVED",
        "customer_document_hash": "HASH_STR_01",
        "card_pan_masked": None,
        "transaction_ts": "2026-12-03T12:00:00Z",
        "transaction_date": "2026-12-03",
        "ingestion_date": "2026-12-03",
    }
    bad_event = dict(valid_event, event_id="EVT_STR_BAD", gross_amount=-10.0)
    return [
        json.dumps(valid_event).encode("utf-8"),
        json.dumps(valid_event).encode("utf-8"),  # intentional duplicate
        json.dumps(bad_event).encode("utf-8"),
        b"{malformed-json",
    ]


def _attach_ingested_at(record: dict[str, Any]) -> dict[str, Any]:
    enriched = dict(record)
    enriched["ingested_at"] = datetime.now(UTC).isoformat()
    return enriched


def build_streaming_pipeline(
    p: beam.Pipeline, opts: ReconciliationIngestionOptions, project_id: str
) -> None:
    """Construct the streaming contract-driven Beam graph with windowed dedup and DLQ."""
    test_mode = str(opts.test_mode).strip().lower() == "true"
    contract = load_contract_spec(opts.contract_path)

    if test_mode:
        raw_messages = p | "CreateTestStream" >> beam.Create(_sample_stream_messages())
    else:
        raw_messages = p | "ReadPubSub" >> ReadFromPubSub(subscription=opts.input_subscription)

    parsed = raw_messages | "ParseJson" >> beam.ParDo(
        ParsePubSubJsonDoFn(contract_name=contract["name"])
    ).with_outputs(VALID_TAG, DLQ_TAG)

    deduped = parsed[VALID_TAG] | "DeduplicateWindow" >> DeduplicateByEventId(
        window_seconds=opts.window_seconds
    )

    validated = deduped | "ValidateContract" >> beam.ParDo(
        ValidateAgainstContractDoFn(contract=contract, reference_date=opts.reference_date)
    ).with_outputs(VALID_TAG, DLQ_TAG)

    valid_rows = validated[VALID_TAG] | "AddIngestedAt" >> beam.Map(_attach_ingested_at)
    windowed_parse_dlq = parsed[DLQ_TAG] | "WindowParseDlq" >> beam.WindowInto(
        beam.window.FixedWindows(opts.window_seconds)
    )
    all_dlq = (windowed_parse_dlq, validated[DLQ_TAG]) | "MergeDlq" >> beam.Flatten()

    if test_mode:
        _ = valid_rows | "LogValidStream" >> beam.LogElements(
            level=logging.WARNING, prefix="VALID: "
        )
        _ = all_dlq | "LogDlqStream" >> beam.LogElements(level=logging.WARNING, prefix="DLQ: ")
    else:
        _ = valid_rows | "WriteBronzeStreamBQ" >> WriteToBigQuery(
            table=opts.output_table,
            method=WriteToBigQuery.Method.STREAMING_INSERTS,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        )
        if opts.dlq_topic:
            _ = (
                all_dlq
                | "EncodeDlqBytes" >> beam.Map(lambda r: json.dumps(r).encode("utf-8"))
                | "PublishDlqPubSub" >> WriteToPubSub(topic=opts.dlq_topic)
            )

        # Windowed observability heartbeat to Firestore
        valid_win = (
            valid_rows
            | "CountValidWindow" >> beam.combiners.Count.Globally().without_defaults()
            | "TagValidWin" >> beam.Map(lambda n: ("win", ("valid_count", n)))
        )
        dlq_win = (
            all_dlq
            | "CountDlqWindow" >> beam.combiners.Count.Globally().without_defaults()
            | "TagDlqWin" >> beam.Map(lambda n: ("win", ("dlq_count", n)))
        )
        _ = (
            (valid_win, dlq_win)
            | "FlattenWinCounts" >> beam.Flatten()
            | "GroupWinCounts" >> beam.GroupByKey()
            | "BuildWinSummary" >> beam.Map(lambda kv: dict(kv[1], status="STREAMING_ACTIVE"))
            | "WriteFirestoreHeartbeat"
            >> beam.ParDo(
                RecordFirestoreRunStateDoFn(
                    project_id=project_id,
                    collection_name=opts.firestore_collection,
                    run_id=opts.run_id,
                    source_name="gateway_events_stream",
                    mode="STREAMING",
                    enabled=True,
                )
            )
        )


def run(argv: list[str] | None = None) -> None:
    """Entrypoint for Streaming Flex Template."""
    pipeline_options = PipelineOptions(argv)
    opts = pipeline_options.view_as(ReconciliationIngestionOptions)
    gcp_opts = pipeline_options.view_as(GoogleCloudOptions)
    test_mode = str(opts.test_mode).strip().lower() == "true"
    if not test_mode:
        pipeline_options.view_as(StandardOptions).streaming = True
    project_id = gcp_opts.project or ""

    with beam.Pipeline(options=pipeline_options) as p:
        build_streaming_pipeline(p, opts, project_id=project_id)


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
