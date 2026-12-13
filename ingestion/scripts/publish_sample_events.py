"""Controlled Pub/Sub publisher for testing the Dataflow Streaming Flex Template."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime

from google.cloud import pubsub_v1


def build_sample_payloads(
    valid_count: int = 50,
    duplicate_count: int = 10,
    invalid_count: int = 5,
    malformed_count: int = 3,
    batch_tag: str = "smoke",
) -> list[bytes]:
    """Generate valid, duplicated, contract-invalid, and malformed JSON messages."""
    now_iso = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    products = ["PIX", "CREDITO_AVISTA", "CREDITO_PARCELADO", "DEBITO", "BOLETO"]
    acquirers = ["ACQ_STONE", "ACQ_CIELO", "ACQ_REDE", "ACQ_PAGSEGURO", "ACQ_ADIQ"]

    messages: list[bytes] = []
    valid_events: list[dict] = []

    for i in range(1, valid_count + 1):
        prod = products[i % len(products)]
        gross = round(50.0 + i * 7.25, 2)
        rate = 0.009 if prod == "PIX" else 0.025
        fee = round(gross * rate, 2)
        evt = {
            "event_id": f"EVT_STR_{batch_tag}_{i:04d}",
            "transaction_id": f"TX_STR_{batch_tag}_{i:04d}",
            "order_id": f"ORD_STR_{batch_tag}_{i:04d}",
            "merchant_id": "MERCHANT_MEGA_001" if i % 2 == 0 else f"MERCHANT_{(i % 50) + 2:04d}",
            "acquirer_id": acquirers[i % len(acquirers)],
            "product_type": prod,
            "installments": 3 if prod == "CREDITO_PARCELADO" else 1,
            "gross_amount": gross,
            "mdr_rate_applied": rate,
            "mdr_fee_amount": fee,
            "net_amount": round(gross - fee, 2),
            "currency": "BRL",
            "gateway_status": "APPROVED",
            "customer_document_hash": f"HASH_STR_{i:06d}",
            "card_pan_masked": None if prod in ("PIX", "BOLETO") else f"411111******{1000 + i}",
            "transaction_ts": now_iso,
            "transaction_date": "2026-12-03",
            "ingestion_date": "2026-12-03",
        }
        valid_events.append(evt)
        messages.append(json.dumps(evt).encode("utf-8"))

    # Duplicate existing event_ids to test FixedWindows deduplication
    for i in range(min(duplicate_count, len(valid_events))):
        messages.append(json.dumps(valid_events[i]).encode("utf-8"))

    # Contract-invalid events (negative amount, future date, invalid product)
    for i in range(invalid_count):
        bad = dict(valid_events[0])
        bad["event_id"] = f"EVT_STR_BAD_{batch_tag}_{i:03d}"
        if i % 3 == 0:
            bad["gross_amount"] = -25.0
        elif i % 3 == 1:
            bad["transaction_date"] = "2027-06-01"
        else:
            bad["product_type"] = "CRYPTO_INVALID"
        messages.append(json.dumps(bad).encode("utf-8"))

    # Malformed raw bytes to test ParsePubSubJsonDoFn DLQ routing
    for i in range(malformed_count):
        messages.append(f"{{corrupted_json_payload_{batch_tag}_{i}".encode())

    return messages


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish controlled sample events to Pub/Sub.")
    parser.add_argument("--project-id", default="fin-recon-leandro-dev")
    parser.add_argument("--topic-id", default="gateway-events-topic")
    parser.add_argument("--valid-count", type=int, default=50)
    parser.add_argument("--duplicate-count", type=int, default=10)
    parser.add_argument("--invalid-count", type=int, default=5)
    parser.add_argument("--malformed-count", type=int, default=3)
    parser.add_argument("--batch-tag", default="smoke")
    args = parser.parse_args()

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(args.project_id, args.topic_id)

    payloads = build_sample_payloads(
        valid_count=args.valid_count,
        duplicate_count=args.duplicate_count,
        invalid_count=args.invalid_count,
        malformed_count=args.malformed_count,
        batch_tag=args.batch_tag,
    )
    futures = [publisher.publish(topic_path, data=payload) for payload in payloads]
    for fut in futures:
        fut.result(timeout=30)

    print(
        json.dumps(
            {
                "topic": topic_path,
                "published_total": len(payloads),
                "valid": args.valid_count,
                "duplicates": args.duplicate_count,
                "contract_invalid": args.invalid_count,
                "malformed_json": args.malformed_count,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
