"""Contract-driven Apache Beam Batch Ingestion Pipeline (GCS Raw -> BigQuery Bronze + DLQ)."""

from __future__ import annotations

import json
import logging
from typing import Any

import apache_beam as beam
from apache_beam.io import ReadFromParquet, WriteToBigQuery, WriteToParquet, WriteToText
from apache_beam.options.pipeline_options import GoogleCloudOptions, PipelineOptions

from ingestion.beam_pipeline.transforms import (
    DLQ_TAG,
    VALID_TAG,
    ReconciliationIngestionOptions,
    RecordFirestoreRunStateDoFn,
    ValidateAgainstContractDoFn,
    build_pyarrow_schema,
    load_contract_spec,
)

LOGGER = logging.getLogger(__name__)


def _sample_test_records() -> list[dict[str, Any]]:
    return [
        {
            "event_id": "EVT_TEST_001",
            "transaction_id": "TX_TEST_001",
            "order_id": "ORD_TEST_001",
            "merchant_id": "MERCHANT_MEGA_001",
            "acquirer_id": "ACQ_STONE",
            "product_type": "PIX",
            "installments": 1,
            "gross_amount": 120.50,
            "mdr_rate_applied": 0.009,
            "mdr_fee_amount": 1.08,
            "net_amount": 119.42,
            "currency": "BRL",
            "gateway_status": "APPROVED",
            "customer_document_hash": "HASH_00000001",
            "card_pan_masked": None,
            "transaction_ts": "2026-12-03T10:00:00Z",
            "transaction_date": "2026-12-03",
            "ingestion_date": "2026-12-03",
        },
        {
            "event_id": "EVT_TEST_BAD",
            "transaction_id": "TX_TEST_BAD",
            "order_id": "ORD_TEST_BAD",
            "merchant_id": "MERCHANT_MEGA_001",
            "acquirer_id": "ACQ_STONE",
            "product_type": "CRYPTO_INVALID",
            "installments": 1,
            "gross_amount": -50.0,
            "mdr_rate_applied": 0.009,
            "mdr_fee_amount": 0.0,
            "net_amount": 0.0,
            "currency": "BRL",
            "gateway_status": "APPROVED",
            "customer_document_hash": "HASH_00000002",
            "card_pan_masked": None,
            "transaction_ts": "2026-12-03T10:01:00Z",
            "transaction_date": "2027-01-15",
            "ingestion_date": "2026-12-03",
        },
    ]


def build_batch_pipeline(
    p: beam.Pipeline, opts: ReconciliationIngestionOptions, project_id: str
) -> None:
    """Construct the batch contract-driven Beam graph."""
    test_mode = str(opts.test_mode).strip().lower() == "true"
    contract = load_contract_spec(opts.contract_path)
    pa_schema = build_pyarrow_schema(contract)

    if test_mode:
        records = p | "CreateTestRecords" >> beam.Create(_sample_test_records())
    else:
        records = p | "ReadRawParquet" >> ReadFromParquet(opts.input_path)

    validated = records | "ValidateContract" >> beam.ParDo(
        ValidateAgainstContractDoFn(contract=contract, reference_date=opts.reference_date)
    ).with_outputs(VALID_TAG, DLQ_TAG)

    valid_pcoll = validated[VALID_TAG]
    dlq_pcoll = validated[DLQ_TAG]

    if test_mode:
        _ = valid_pcoll | "LogValidTest" >> beam.LogElements(
            level=logging.WARNING, prefix="VALID: "
        )
        _ = dlq_pcoll | "LogDlqTest" >> beam.LogElements(level=logging.WARNING, prefix="DLQ: ")
    else:
        _ = valid_pcoll | "WriteBronzeBigQuery" >> WriteToBigQuery(
            table=opts.output_table,
            method=WriteToBigQuery.Method.FILE_LOADS,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            custom_gcs_temp_location=f"{opts.curated_output_prefix.rstrip('/')}/bq_temp",
        )
        if opts.curated_output_prefix:
            _ = valid_pcoll | "WriteCuratedParquet" >> WriteToParquet(
                file_path_prefix=f"{opts.curated_output_prefix.rstrip('/')}/part",
                schema=pa_schema,
                file_name_suffix=".parquet",
                codec="snappy",
            )
        if opts.dlq_output_prefix:
            _ = (
                dlq_pcoll
                | "SerializeDlqJson" >> beam.Map(lambda row: json.dumps(row, ensure_ascii=False))
                | "WriteDlqJsonl"
                >> WriteToText(
                    file_path_prefix=f"{opts.dlq_output_prefix.rstrip('/')}/dlq",
                    file_name_suffix=".jsonl",
                )
            )

    valid_count = valid_pcoll | "CountValid" >> beam.combiners.Count.Globally()
    dlq_count = dlq_pcoll | "CountDlq" >> beam.combiners.Count.Globally()

    _ = (
        (
            valid_count | "TagValidCount" >> beam.Map(lambda n: ("run", ("valid_count", n))),
            dlq_count | "TagDlqCount" >> beam.Map(lambda n: ("run", ("dlq_count", n))),
        )
        | "FlattenCounts" >> beam.Flatten()
        | "GroupRunCounts" >> beam.GroupByKey()
        | "FormatRunSummary" >> beam.Map(lambda kv: dict(kv[1], status="COMPLETED"))
        | "WriteFirestoreState"
        >> beam.ParDo(
            RecordFirestoreRunStateDoFn(
                project_id=project_id,
                collection_name=opts.firestore_collection,
                run_id=opts.run_id,
                source_name=opts.source_name,
                mode="BATCH",
                enabled=not test_mode,
            )
        )
    )


def run(argv: list[str] | None = None) -> None:
    """Entrypoint for Batch Flex Template."""
    pipeline_options = PipelineOptions(argv)
    opts = pipeline_options.view_as(ReconciliationIngestionOptions)
    gcp_opts = pipeline_options.view_as(GoogleCloudOptions)
    project_id = gcp_opts.project or ""

    with beam.Pipeline(options=pipeline_options) as p:
        build_batch_pipeline(p, opts, project_id=project_id)


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
