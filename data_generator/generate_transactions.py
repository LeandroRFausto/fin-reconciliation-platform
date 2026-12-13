"""Vectorized synthetic financial dataset generator (Polars + NumPy + PyArrow).

Generates correlated gateway_events, bank_settlement, erp_orders, merchants_raw,
and historical taxas_mdr datasets with controlled anomalies and 60% merchant skew.
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

ACQUIRERS = ["ACQ_STONE", "ACQ_CIELO", "ACQ_REDE", "ACQ_PAGSEGURO", "ACQ_ADIQ"]
PRODUCTS = ["PIX", "CREDITO_AVISTA", "CREDITO_PARCELADO", "DEBITO", "BOLETO"]
PRODUCT_PROBS = [0.35, 0.25, 0.20, 0.15, 0.05]

# Cross-month window (Nov/2026 -> Dec/2026) to exercise daily carry-over and monthly closing
TX_DATES = [
    date(2026, 11, 28),
    date(2026, 11, 29),
    date(2026, 11, 30),
    date(2026, 12, 1),
    date(2026, 12, 2),
    date(2026, 12, 3),
]

BASE_MDR_NOV = {
    "PIX": 0.008,
    "DEBITO": 0.015,
    "BOLETO": 0.018,
    "CREDITO_AVISTA": 0.025,
    "CREDITO_PARCELADO": 0.038,
}

# December rate adjustment (exercises SCD Type 2 historical rate matching in Phase 4)
BASE_MDR_DEC = {
    "PIX": 0.009,
    "DEBITO": 0.016,
    "BOLETO": 0.017,
    "CREDITO_AVISTA": 0.027,
    "CREDITO_PARCELADO": 0.041,
}


def build_taxas_mdr(ingestion_date: date) -> pl.DataFrame:
    """Build historical MDR rates with two effective periods across the month boundary."""
    rows: list[dict[str, Any]] = []
    for acq_idx, acq in enumerate(ACQUIRERS):
        acq_spread = round(acq_idx * 0.0005, 4)
        for prod in PRODUCTS:
            rows.append(
                {
                    "rate_id": f"{acq}_{prod}_202611",
                    "acquirer_id": acq,
                    "product_type": prod,
                    "mdr_rate": round(BASE_MDR_NOV[prod] + acq_spread, 4),
                    "effective_from": date(2026, 11, 1),
                    "effective_to": date(2026, 11, 30),
                    "updated_at": "2026-11-01T00:00:00Z",
                    "ingestion_date": ingestion_date,
                }
            )
            rows.append(
                {
                    "rate_id": f"{acq}_{prod}_202612",
                    "acquirer_id": acq,
                    "product_type": prod,
                    "mdr_rate": round(BASE_MDR_DEC[prod] + acq_spread, 4),
                    "effective_from": date(2026, 12, 1),
                    "effective_to": date(2099, 12, 31),
                    "updated_at": "2026-12-01T00:00:00Z",
                    "ingestion_date": ingestion_date,
                }
            )
    return pl.DataFrame(rows)


def build_merchants_raw(ingestion_date: date, num_merchants: int = 500) -> pl.DataFrame:
    """Build PF/PJ merchant dimension table with ~5% intentional duplicate records."""
    rng = np.random.default_rng(101)
    merchant_ids = ["MERCHANT_MEGA_001"] + [
        f"MERCHANT_{i:04d}" for i in range(2, num_merchants + 1)
    ]
    person_types = ["PJ"] + list(rng.choice(["PF", "PJ"], size=num_merchants - 1, p=[0.30, 0.70]))
    documents = [
        f"DOC_{pt}_{10000000000 + idx}" for idx, pt in enumerate(person_types, start=1)
    ]
    accounts = [f"341-{1000 + (idx % 900)}-{10000 + idx}" for idx in range(1, num_merchants + 1)]
    updated_ats = [
        "2026-11-15T10:00:00Z" if idx % 2 == 0 else "2026-11-25T14:30:00Z"
        for idx in range(num_merchants)
    ]

    base_df = pl.DataFrame(
        {
            "merchant_id": merchant_ids,
            "person_type": person_types,
            "document_number": documents,
            "legal_name": [f"Comercio {mid}" for mid in merchant_ids],
            "merchant_bank_account": accounts,
            "is_mega_marketplace": [mid == "MERCHANT_MEGA_001" for mid in merchant_ids],
            "updated_at": updated_ats,
            "ingestion_date": [ingestion_date] * num_merchants,
        }
    )

    # Inject ~5% duplicate PF/PJ records with older updated_at for deduplication testing
    dup_count = max(1, int(num_merchants * 0.05))
    dup_df = base_df.slice(1, dup_count).with_columns(
        pl.lit("2026-10-01T08:00:00Z").alias("updated_at"),
        (pl.col("merchant_id") + "_OLD").alias("merchant_id"),
    )
    return pl.concat([base_df, dup_df])


def _rate_lookup_map(taxas_df: pl.DataFrame) -> dict[tuple[str, str, int], float]:
    """Return fast lookup {(acquirer_id, product_type, month): mdr_rate}."""
    lookup: dict[tuple[str, str, int], float] = {}
    for row in taxas_df.to_dicts():
        month = row["effective_from"].month
        lookup[(row["acquirer_id"], row["product_type"], month)] = float(row["mdr_rate"])
    return lookup


def _generate_chunk(
    chunk_size: int,
    offset: int,
    ingestion_date: date,
    rng: np.random.Generator,
    rate_lookup: dict[tuple[str, str, int], float],
    merchants_tail: list[str],
    bank_account_map: dict[str, str],
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, dict[str, int]]:
    """Generate one vectorized chunk of gateway, bank_settlement, and erp_orders."""
    seq = np.arange(offset, offset + chunk_size, dtype=np.int64)
    tx_ids = [f"TX_{i:09d}" for i in seq]
    ord_ids = [f"ORD_{i:09d}" for i in seq]
    evt_ids = [f"EVT_{i:09d}" for i in seq]

    # Skew: 60% MERCHANT_MEGA_001, 40% uniform over MERCHANT_0002..MERCHANT_0500
    is_mega = rng.random(chunk_size) < 0.60
    other_idx = rng.integers(0, len(merchants_tail), size=chunk_size)
    merchant_ids = [
        "MERCHANT_MEGA_001" if mega else merchants_tail[idx]
        for mega, idx in zip(is_mega, other_idx, strict=False)
    ]

    acq_idx = rng.integers(0, len(ACQUIRERS), size=chunk_size)
    acquirer_ids = [ACQUIRERS[i] for i in acq_idx]

    prod_idx = rng.choice(len(PRODUCTS), size=chunk_size, p=PRODUCT_PROBS)
    product_types = [PRODUCTS[i] for i in prod_idx]

    # Installments: 1 for non-installment products, 2..12 for CREDITO_PARCELADO
    rand_inst = rng.integers(2, 13, size=chunk_size, dtype=np.int32)
    installments = np.where(prod_idx == 2, rand_inst, np.int32(1))

    gross_amounts = np.round(rng.uniform(15.0, 2500.0, size=chunk_size), 2)

    date_idx = rng.integers(0, len(TX_DATES), size=chunk_size)
    tx_dates = [TX_DATES[i] for i in date_idx]
    tx_months = [d.month for d in tx_dates]
    tx_timestamps = [
        f"{d.isoformat()}T{(i % 24):02d}:{(i % 60):02d}:00Z"
        for d, i in zip(tx_dates, seq, strict=False)
    ]

    mdr_rates = np.array(
        [
            rate_lookup[(a, p, m)]
            for a, p, m in zip(acquirer_ids, product_types, tx_months, strict=False)
        ],
        dtype=np.float64,
    )
    mdr_fees = np.round(gross_amounts * mdr_rates, 2)
    net_amounts = np.round(gross_amounts - mdr_fees, 2)

    # Statuses & anomalies (~0.5% chargeback without settlement, ~0.7% orphan gateway)
    anomaly_roll = rng.random(chunk_size)
    is_chargeback = anomaly_roll < 0.005
    is_orphan = (anomaly_roll >= 0.005) & (anomaly_roll < 0.012)
    gateway_statuses = np.where(is_chargeback, "CHARGEBACK", "APPROVED").tolist()

    doc_hashes = [f"HASH_{(i % 250000):08d}" for i in seq]
    card_products = ("CREDITO_AVISTA", "CREDITO_PARCELADO", "DEBITO")
    card_pans = [
        f"411111******{(i % 9000) + 1000}" if p in card_products else None
        for i, p in zip(seq, product_types, strict=False)
    ]

    gateway_base = pl.DataFrame(
        {
            "event_id": evt_ids,
            "transaction_id": tx_ids,
            "order_id": ord_ids,
            "merchant_id": merchant_ids,
            "acquirer_id": acquirer_ids,
            "product_type": product_types,
            "installments": pl.Series(installments, dtype=pl.Int32),
            "gross_amount": gross_amounts,
            "mdr_rate_applied": mdr_rates,
            "mdr_fee_amount": mdr_fees,
            "net_amount": net_amounts,
            "currency": ["BRL"] * chunk_size,
            "gateway_status": gateway_statuses,
            "customer_document_hash": doc_hashes,
            "card_pan_masked": card_pans,
            "transaction_ts": tx_timestamps,
            "transaction_date": tx_dates,
            "ingestion_date": [ingestion_date] * chunk_size,
        }
    )

    # ERP orders (1:1 expected ledger)
    erp_df = pl.DataFrame(
        {
            "order_id": ord_ids,
            "transaction_id": tx_ids,
            "merchant_id": merchant_ids,
            "product_type": product_types,
            "expected_gross_amount": gross_amounts,
            "order_status": ["DISPUTED" if cb else "CONFIRMED" for cb in is_chargeback],
            "order_date": tx_dates,
            "ingestion_date": [ingestion_date] * chunk_size,
        }
    )

    # Bank settlement (excludes ~0.5% chargebacks and ~0.7% gateway orphans)
    settled_mask = ~(is_chargeback | is_orphan)
    settled_indices = np.nonzero(settled_mask)[0]
    n_settled = len(settled_indices)

    # Late-arriving data (~12% D+1..D+3) and MDR cent divergence (~0.8%)
    late_roll = rng.random(n_settled)
    delay_days = np.where(late_roll < 0.12, rng.integers(1, 4, size=n_settled), 0)
    div_mask = rng.random(n_settled) < 0.008
    div_delta = np.where(div_mask, np.round(rng.uniform(0.05, 1.50, size=n_settled), 2), 0.0)

    s_tx_ids = [tx_ids[i] for i in settled_indices]
    s_merchants = [merchant_ids[i] for i in settled_indices]
    s_acquirers = [acquirer_ids[i] for i in settled_indices]
    s_products = [product_types[i] for i in settled_indices]
    s_tx_dates = [tx_dates[i] for i in settled_indices]
    s_settle_dates = [
        d + timedelta(days=int(delay)) for d, delay in zip(s_tx_dates, delay_days, strict=False)
    ]
    s_gross = gross_amounts[settled_indices]
    s_mdr_fee = np.round(mdr_fees[settled_indices] + div_delta, 2)
    s_net = np.round(np.maximum(0.0, net_amounts[settled_indices] - div_delta), 2)
    s_accounts = [bank_account_map[m] for m in s_merchants]

    settlement_df = pl.DataFrame(
        {
            "settlement_id": [f"STL_{tx_id[3:]}" for tx_id in s_tx_ids],
            "transaction_id": s_tx_ids,
            "merchant_id": s_merchants,
            "acquirer_id": s_acquirers,
            "product_type": s_products,
            "settled_gross_amount": s_gross,
            "settled_mdr_fee": s_mdr_fee,
            "settled_net_amount": s_net,
            "settlement_date": s_settle_dates,
            "transaction_date": s_tx_dates,
            "settlement_status": ["SETTLED"] * n_settled,
            "merchant_bank_account": s_accounts,
            "ingestion_date": [ingestion_date] * n_settled,
        }
    )

    # Webhook duplicate injection (~1.5% exact duplicate rows in gateway_events)
    dup_count = max(1, int(chunk_size * 0.015))
    dup_rows = gateway_base.slice(0, dup_count)

    # Corrupted records injection for DLQ (~0.2% split equally across 3 contract violations)
    bad_count = max(3, int(chunk_size * 0.002))
    third = bad_count // 3
    bad_slice = gateway_base.slice(dup_count, bad_count)
    bad_part1 = bad_slice.slice(0, third).with_columns(
        (pl.col("event_id") + "_BAD_AMT").alias("event_id"),
        pl.lit(-15.0).alias("gross_amount"),
    )
    bad_part2 = bad_slice.slice(third, third).with_columns(
        (pl.col("event_id") + "_BAD_DATE").alias("event_id"),
        pl.lit(date(2027, 1, 15)).alias("transaction_date"),
    )
    bad_part3 = bad_slice.slice(2 * third, bad_count - 2 * third).with_columns(
        (pl.col("event_id") + "_BAD_PROD").alias("event_id"),
        pl.lit("CRYPTO_INVALID").alias("product_type"),
    )

    gateway_df = pl.concat([gateway_base, dup_rows, bad_part1, bad_part2, bad_part3])

    stats = {
        "base_rows": chunk_size,
        "gateway_rows": gateway_df.height,
        "settlement_rows": settlement_df.height,
        "erp_rows": erp_df.height,
        "duplicate_webhooks": dup_count,
        "corrupted_dlq_rows": bad_count,
        "chargeback_orphans": int(is_chargeback.sum()),
        "gateway_orphans": int(is_orphan.sum()),
        "late_arrivals": int((delay_days > 0).sum()),
        "mdr_divergences": int(div_mask.sum()),
    }
    return gateway_df, settlement_df, erp_df, stats


def generate_dataset(
    num_transactions: int = 5_000_000,
    output_dir: Path = Path("data_local"),
    ingestion_date: date = date(2026, 12, 3),
    seed: int = 42,
    num_parts: int = 4,
) -> dict[str, Any]:
    """Generate all synthetic Parquet sources and a corrupted sample test file."""
    start = time.perf_counter()
    rng = np.random.default_rng(seed)

    part_tag = f"ingestion_date={ingestion_date.isoformat()}"
    gw_dir = output_dir / "gateway_events" / part_tag
    stl_dir = output_dir / "bank_settlement" / part_tag
    erp_dir = output_dir / "erp_orders" / part_tag
    merch_dir = output_dir / "merchants_raw" / part_tag
    mdr_dir = output_dir / "taxas_mdr" / part_tag
    bad_dir = output_dir / "corrupted_sample_test"

    for d in (gw_dir, stl_dir, erp_dir, merch_dir, mdr_dir, bad_dir):
        d.mkdir(parents=True, exist_ok=True)

    taxas_df = build_taxas_mdr(ingestion_date)
    merchants_df = build_merchants_raw(ingestion_date)
    taxas_df.write_parquet(mdr_dir / "part-000.parquet", compression="snappy")
    merchants_df.write_parquet(merch_dir / "part-000.parquet", compression="snappy")

    rate_lookup = _rate_lookup_map(taxas_df)
    merchants_clean = merchants_df.filter(~pl.col("merchant_id").str.ends_with("_OLD"))
    bank_account_map = {
        row["merchant_id"]: row["merchant_bank_account"] for row in merchants_clean.to_dicts()
    }
    merchants_tail = [m for m in bank_account_map if m != "MERCHANT_MEGA_001"]

    effective_parts = max(1, min(num_parts, num_transactions))
    base_chunk = num_transactions // effective_parts
    remainder = num_transactions % effective_parts

    totals: dict[str, int] = {}
    offset = 1
    first_bad_sample: pl.DataFrame | None = None

    for part_idx in range(effective_parts):
        chunk_size = base_chunk + (1 if part_idx < remainder else 0)
        gw_df, stl_df, erp_df, stats = _generate_chunk(
            chunk_size=chunk_size,
            offset=offset,
            ingestion_date=ingestion_date,
            rng=rng,
            rate_lookup=rate_lookup,
            merchants_tail=merchants_tail,
            bank_account_map=bank_account_map,
        )
        offset += chunk_size

        suffix = f"part-{part_idx:03d}.parquet"
        gw_df.write_parquet(gw_dir / suffix, compression="snappy")
        stl_df.write_parquet(stl_dir / suffix, compression="snappy")
        erp_df.write_parquet(erp_dir / suffix, compression="snappy")

        if first_bad_sample is None:
            sample_n = min(1000, gw_df.height)
            first_bad_sample = gw_df.slice(0, sample_n).with_columns(
                pl.lit(-99.0).alias("gross_amount"),
                pl.lit("CRYPTO_INVALID").alias("product_type"),
                pl.lit(date(2027, 1, 15)).alias("transaction_date"),
            )

        for k, v in stats.items():
            totals[k] = totals.get(k, 0) + v

    if first_bad_sample is not None:
        first_bad_sample.write_parquet(bad_dir / "gateway_events_bad.parquet", compression="snappy")

    elapsed = round(time.perf_counter() - start, 2)
    total_bytes = sum(
        p.stat().st_size
        for sub in ("gateway_events", "bank_settlement", "erp_orders", "merchants_raw", "taxas_mdr")
        for p in (output_dir / sub / part_tag).glob("*.parquet")
    )

    return {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "ingestion_date": ingestion_date.isoformat(),
        "elapsed_seconds": elapsed,
        "total_size_mb": round(total_bytes / (1024 * 1024), 2),
        "merchants_rows": merchants_df.height,
        "taxas_mdr_rows": taxas_df.height,
        "counts": totals,
    }


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint for generating synthetic reconciliation datasets."""
    parser = argparse.ArgumentParser(description="Generate synthetic financial Parquet datasets.")
    parser.add_argument("--num-transactions", type=int, default=5_000_000)
    parser.add_argument("--output-dir", type=Path, default=Path("data_local"))
    parser.add_argument("--ingestion-date", type=date.fromisoformat, default=date(2026, 12, 3))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--num-parts", type=int, default=4)
    args = parser.parse_args(argv)

    summary = generate_dataset(
        num_transactions=args.num_transactions,
        output_dir=args.output_dir,
        ingestion_date=args.ingestion_date,
        seed=args.seed,
        num_parts=args.num_parts,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
