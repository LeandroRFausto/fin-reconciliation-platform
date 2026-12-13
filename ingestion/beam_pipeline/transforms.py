"""Shared Apache Beam transforms for contract-driven validation, dedup and Firestore state."""

from __future__ import annotations

import json
import logging
from datetime import UTC, date, datetime
from typing import Any

import apache_beam as beam
import pyarrow as pa
import yaml
from apache_beam import pvalue
from apache_beam.io.filesystems import FileSystems
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms.window import FixedWindows

LOGGER = logging.getLogger(__name__)


class ReconciliationIngestionOptions(PipelineOptions):
    """Shared runtime parameters for Batch and Streaming Contract-Driven Flex Templates."""

    @classmethod
    def _add_argparse_args(cls, parser) -> None:
        parser.add_argument("--source_name", default="gateway_events", help="Logical source name")
        parser.add_argument("--input_path", default="", help="GCS Parquet glob path (Batch)")
        parser.add_argument(
            "--input_subscription",
            default="",
            help="Full Pub/Sub subscription path (Streaming)",
        )
        parser.add_argument(
            "--contract_path",
            default="/template/contracts/gateway_events.yaml",
            help="Local or GCS path to YAML Data Contract",
        )
        parser.add_argument(
            "--output_table", default="", help="BigQuery target PROJECT:DATASET.TABLE"
        )
        parser.add_argument(
            "--curated_output_prefix", default="", help="GCS staging Parquet prefix (Batch)"
        )
        parser.add_argument("--dlq_output_prefix", default="", help="GCS DLQ JSONL prefix (Batch)")
        parser.add_argument("--dlq_topic", default="", help="Pub/Sub DLQ topic path (Streaming)")
        parser.add_argument(
            "--reference_date",
            default="2026-12-03",
            help="Reference date (YYYY-MM-DD) for future-date validation",
        )
        parser.add_argument(
            "--window_seconds",
            type=int,
            default=60,
            help="FixedWindow duration in seconds for at-least-once event_id deduplication",
        )
        parser.add_argument(
            "--run_id",
            default=f"run_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}",
            help="Unique run identifier for Firestore observability",
        )
        parser.add_argument(
            "--firestore_collection",
            default="reconciliation_runs",
            help="Firestore collection for pipeline run state",
        )
        parser.add_argument(
            "--test_mode",
            default="False",
            help="String boolean ('True'/'False') for synthetic smoke test",
        )

VALID_TAG = "valid"
DLQ_TAG = "dlq"

_PA_TYPE_MAP = {
    "string": pa.string(),
    "int32": pa.int64(),
    "int64": pa.int64(),
    "float64": pa.float64(),
    "date": pa.string(),
    "timestamp": pa.string(),
}


def load_contract_spec(contract_path: str) -> dict[str, Any]:
    """Load a YAML Data Contract from local disk or GCS (gs://...)."""
    with FileSystems.open(contract_path) as handle:
        return yaml.safe_load(handle.read().decode("utf-8"))


def build_pyarrow_schema(contract: dict[str, Any]) -> pa.Schema:
    """Build a PyArrow schema dynamically from a YAML Data Contract."""
    fields = [
        pa.field(col["name"], _PA_TYPE_MAP.get(col["type"], pa.string()), nullable=True)
        for col in contract["columns"]
    ]
    return pa.schema(fields)


def _normalize_value(value: Any) -> Any:
    """Convert dates/datetimes/numpy scalars into JSON & BigQuery friendly Python primitives."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if hasattr(value, "item"):
        return value.item()
    return value


def normalize_record(record: dict[str, Any]) -> dict[str, Any]:
    """Normalize all values of a record dictionary."""
    return {k: _normalize_value(v) for k, v in record.items()}


def validate_record(
    record: dict[str, Any],
    contract: dict[str, Any],
    reference_date: str,
) -> tuple[bool, dict[str, Any]]:
    """Validate a single record against a parsed YAML contract.

    Returns (True, clean_record) or (False, dlq_record_with_rejection_reason).
    """
    normalized = normalize_record(record)
    ref_date = date.fromisoformat(reference_date)
    columns = contract["columns"]

    missing_cols = [c["name"] for c in columns if c["name"] not in normalized]
    if missing_cols:
        return False, _build_dlq_payload(
            normalized,
            f"MISSING_REQUIRED_COLUMN:{','.join(missing_cols)}",
            contract["name"],
        )

    for col in columns:
        name = col["name"]
        val = normalized.get(name)

        if not col.get("nullable", True) and val is None:
            return False, _build_dlq_payload(
                normalized, f"NULL_REQUIRED_FIELD:{name}", contract["name"]
            )

        if val is None:
            continue

        allowed = col.get("allowed_values")
        if allowed is not None and val not in allowed:
            return False, _build_dlq_payload(
                normalized, f"INVALID_DOMAIN_VALUE:{name}", contract["name"]
            )

        min_val = col.get("min")
        if min_val is not None:
            try:
                num_val = float(val)
            except (TypeError, ValueError):
                return False, _build_dlq_payload(
                    normalized, f"INVALID_NUMERIC_TYPE:{name}", contract["name"]
                )
            if num_val < float(min_val):
                code = (
                    "NEGATIVE_OR_ZERO_AMOUNT"
                    if float(min_val) > 0 and "amount" in name
                    else "OUT_OF_RANGE_VALUE"
                )
                return False, _build_dlq_payload(normalized, f"{code}:{name}", contract["name"])

        max_val = col.get("max")
        if max_val is not None:
            try:
                num_val = float(val)
            except (TypeError, ValueError):
                return False, _build_dlq_payload(
                    normalized, f"INVALID_NUMERIC_TYPE:{name}", contract["name"]
                )
            if num_val > float(max_val):
                return False, _build_dlq_payload(
                    normalized, f"OUT_OF_RANGE_VALUE:{name}", contract["name"]
                )

        if col.get("no_future_dates", False):
            try:
                parsed_date = date.fromisoformat(str(val)[:10])
            except ValueError:
                return False, _build_dlq_payload(
                    normalized, f"INVALID_DATE_FORMAT:{name}", contract["name"]
                )
            if parsed_date > ref_date:
                return False, _build_dlq_payload(
                    normalized, f"FUTURE_DATE_VIOLATION:{name}", contract["name"]
                )

    clean = {col["name"]: normalized.get(col["name"]) for col in columns}
    return True, clean


def _build_dlq_payload(
    record: dict[str, Any], rejection_reason: str, contract_name: str
) -> dict[str, Any]:
    return {
        "contract_name": contract_name,
        "rejection_reason": rejection_reason,
        "processed_at": datetime.now(UTC).isoformat(),
        "raw_record": record,
    }


class ValidateAgainstContractDoFn(beam.DoFn):
    """Beam DoFn routing records into 'valid' and 'dlq' outputs using a YAML Data Contract."""

    def __init__(self, contract: dict[str, Any], reference_date: str) -> None:
        self._contract = contract
        self._reference_date = reference_date

    def process(self, element: dict[str, Any]):
        is_valid, payload = validate_record(element, self._contract, self._reference_date)
        if is_valid:
            yield pvalue.TaggedOutput(VALID_TAG, payload)
        else:
            yield pvalue.TaggedOutput(DLQ_TAG, payload)


class ParsePubSubJsonDoFn(beam.DoFn):
    """Decode Pub/Sub message bytes as JSON; route malformed payloads to DLQ."""

    def __init__(self, contract_name: str = "gateway_events") -> None:
        self._contract_name = contract_name

    def process(self, element: bytes):
        try:
            decoded = element.decode("utf-8") if isinstance(element, bytes) else str(element)
            parsed = json.loads(decoded)
            if not isinstance(parsed, dict):
                raise ValueError("JSON root must be an object")
            yield pvalue.TaggedOutput(VALID_TAG, parsed)
        except Exception as exc:  # noqa: BLE001
            raw_text = (
                element.decode("utf-8", errors="replace")
                if isinstance(element, bytes)
                else str(element)
            )
            yield pvalue.TaggedOutput(
                DLQ_TAG,
                {
                    "contract_name": self._contract_name,
                    "rejection_reason": f"MALFORMED_JSON:{type(exc).__name__}",
                    "processed_at": datetime.now(UTC).isoformat(),
                    "raw_payload": raw_text[:1000],
                },
            )


class DeduplicateByEventId(beam.PTransform):
    """Windowed deduplication by event_id to handle Pub/Sub at-least-once delivery."""

    def __init__(self, window_seconds: int = 60) -> None:
        super().__init__()
        self._window_seconds = window_seconds

    def expand(self, pcoll: beam.PCollection) -> beam.PCollection:
        return (
            pcoll
            | "ApplyFixedWindow" >> beam.WindowInto(FixedWindows(self._window_seconds))
            | "KeyByEventId" >> beam.Map(lambda rec: (str(rec.get("event_id") or id(rec)), rec))
            | "GroupByEventId" >> beam.GroupByKey()
            | "KeepFirstPerWindow" >> beam.Map(lambda kv: next(iter(kv[1])))
        )


class RecordFirestoreRunStateDoFn(beam.DoFn):
    """Persist pipeline run observability metrics to Firestore (reconciliation_runs)."""

    def __init__(
        self,
        project_id: str,
        collection_name: str,
        run_id: str,
        source_name: str,
        mode: str,
        enabled: bool = True,
    ) -> None:
        self._project_id = project_id
        self._collection_name = collection_name
        self._run_id = run_id
        self._source_name = source_name
        self._mode = mode
        self._enabled = enabled
        self._client = None

    def setup(self) -> None:
        if self._enabled and self._project_id:
            from google.cloud import firestore

            self._client = firestore.Client(project=self._project_id)

    def process(self, summary: dict[str, Any]):
        doc = {
            "run_id": self._run_id,
            "source_name": self._source_name,
            "mode": self._mode,
            "valid_count": int(summary.get("valid_count", 0)),
            "dlq_count": int(summary.get("dlq_count", 0)),
            "status": summary.get("status", "COMPLETED"),
            "updated_at": datetime.now(UTC).isoformat(),
        }
        if self._client is not None:
            doc_id = f"{self._run_id}_{self._source_name}"
            self._client.collection(self._collection_name).document(doc_id).set(doc, merge=True)
            LOGGER.info("Recorded Firestore state %s/%s: %s", self._collection_name, doc_id, doc)
        else:
            LOGGER.warning("Firestore disabled/test_mode; state payload=%s", doc)
        yield doc
