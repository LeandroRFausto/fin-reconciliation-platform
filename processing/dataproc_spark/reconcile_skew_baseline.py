"""Dataproc Serverless Batch — Spark Skew & Small Files Lab (BASELINE — Unoptimized).

Intentionally disables AQE, skewJoin, and broadcast join, performs skewed merchant
aggregation without salting, and writes 200 small files to establish the 'Before' baseline.
"""

from __future__ import annotations

import argparse
import json
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    parser = argparse.ArgumentParser(description="Spark Skew Lab — Baseline (Unoptimized)")
    parser.add_argument("--raw-bucket", default="gs://fin-recon-leandro-dev-raw")
    parser.add_argument("--staging-bucket", default="gs://fin-recon-leandro-dev-staging")
    parser.add_argument("--ingestion-date", default="2026-12-03")
    args = parser.parse_args()

    t0 = time.perf_counter()
    spark = (
        SparkSession.builder.appName("fin-recon-spark-lab-baseline")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.adaptive.skewJoin.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.shuffle.partitions", "200")
        .getOrCreate()
    )

    part = f"ingestion_date={args.ingestion_date}"
    # Unoptimized: full SELECT * read without column pruning
    gw = spark.read.parquet(f"{args.raw_bucket}/gateway_events/{part}/")
    stl = spark.read.parquet(f"{args.raw_bucket}/bank_settlement/{part}/")
    merch = spark.read.parquet(f"{args.raw_bucket}/merchants_raw/{part}/").filter(
        ~F.col("merchant_id").endswith("_OLD")
    )

    # Filter valid gateway rows
    gw_valid = gw.filter(
        (F.col("gross_amount") >= 0.01)
        & F.col("product_type").isin(
            "PIX", "CREDITO_AVISTA", "CREDITO_PARCELADO", "DEBITO", "BOLETO"
        )
        & (F.col("transaction_date") <= F.lit(args.ingestion_date).cast("date"))
    )

    # SortMergeJoin on skewed merchant_id (MERCHANT_MEGA_001 = 60% of 5M rows!)
    joined = (
        gw_valid.alias("gw")
        .join(stl.alias("stl"), on="transaction_id", how="left")
        .join(merch.alias("m"), F.col("gw.merchant_id") == F.col("m.merchant_id"), how="left")
    )

    div_expr = F.abs(
        F.coalesce(F.col("gw.net_amount") - F.col("stl.settled_net_amount"), F.lit(0.0))
    )
    # Skewed merchant-level aggregation (straggler task on MERCHANT_MEGA_001)
    merchant_agg = joined.groupBy(
        F.col("gw.merchant_id").alias("merchant_id"),
        F.col("gw.product_type").alias("product_type"),
        F.col("m.person_type").alias("person_type"),
    ).agg(
        F.count("*").alias("tx_count"),
        F.round(F.sum("gw.gross_amount"), 2).alias("total_gross_brl"),
        F.round(F.sum(div_expr), 2).alias("total_divergence_brl"),
    )

    print("=== BASELINE PHYSICAL PLAN ===")
    merchant_agg.explain(mode="formatted")

    out_path = f"{args.staging_bucket}/dataproc/lab_baseline/{part}"
    # Unoptimized write: repartition(200) creates 200 small files!
    (
        joined.select(
            F.col("gw.transaction_id"),
            F.col("gw.merchant_id"),
            F.col("gw.product_type"),
            F.col("gw.transaction_date"),
            F.col("gw.gross_amount"),
            F.col("gw.net_amount"),
            F.col("stl.settled_net_amount"),
        )
        .repartition(200)
        .write.mode("overwrite")
        .parquet(out_path)
    )

    agg_rows = merchant_agg.count()
    elapsed = round(time.perf_counter() - t0, 2)
    print(
        "BASELINE_METRICS_JSON="
        + json.dumps(
            {
                "mode": "baseline",
                "elapsed_seconds": elapsed,
                "merchant_product_groups": agg_rows,
                "output_path": out_path,
                "aqe_enabled": False,
                "broadcast_enabled": False,
                "salting_enabled": False,
                "target_output_partitions": 200,
            }
        )
    )
    spark.stop()


if __name__ == "__main__":
    main()
