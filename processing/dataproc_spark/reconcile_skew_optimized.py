"""Dataproc Serverless Batch — Spark Skew & Small Files Lab (OPTIMIZED).

Applies 100% native Spark SQL optimizations (zero Python UDFs):
- AQE + AQE skewJoin + dynamic partition coalescing
- Column pruning & predicate pushdown prior to joins
- Explicit BroadcastHashJoin for small dimensions (merchants_raw, taxas_mdr)
- Explicit Salting (16 buckets) on merchant_id for skewed aggregation (MERCHANT_MEGA_001 = 60%)
- Small-files prevention via coalesce(8) + maxRecordsPerFile=750000
"""

from __future__ import annotations

import argparse
import json
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SALT_BUCKETS = 16


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Spark Skew Lab — Optimized (AQE + Broadcast + Salt)"
    )
    parser.add_argument("--raw-bucket", default="gs://fin-recon-leandro-dev-raw")
    parser.add_argument("--staging-bucket", default="gs://fin-recon-leandro-dev-staging")
    parser.add_argument("--ingestion-date", default="2026-12-03")
    args = parser.parse_args()

    t0 = time.perf_counter()
    spark = (
        SparkSession.builder.appName("fin-recon-spark-lab-optimized")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", str(32 * 1024 * 1024))
        .config("spark.sql.shuffle.partitions", "64")
        .getOrCreate()
    )

    part = f"ingestion_date={args.ingestion_date}"

    # 1. Column pruning + Predicate pushdown BEFORE any shuffle/join
    gw_valid = (
        spark.read.parquet(f"{args.raw_bucket}/gateway_events/{part}/")
        .select(
            "transaction_id",
            "merchant_id",
            "acquirer_id",
            "product_type",
            "transaction_date",
            "gross_amount",
            "mdr_fee_amount",
            "net_amount",
            "gateway_status",
        )
        .filter(
            (F.col("gross_amount") >= 0.01)
            & F.col("product_type").isin(
                "PIX", "CREDITO_AVISTA", "CREDITO_PARCELADO", "DEBITO", "BOLETO"
            )
            & (F.col("transaction_date") <= F.lit(args.ingestion_date).cast("date"))
        )
    )

    stl = spark.read.parquet(f"{args.raw_bucket}/bank_settlement/{part}/").select(
        "transaction_id",
        "settlement_id",
        "settled_net_amount",
        "settlement_date",
    )

    merch = (
        spark.read.parquet(f"{args.raw_bucket}/merchants_raw/{part}/")
        .select("merchant_id", "person_type")
        .filter(~F.col("merchant_id").endswith("_OLD"))
    )

    # 2. AQE-enabled join + explicit BroadcastHashJoin for dimension table
    reconciled = (
        gw_valid.join(stl, on="transaction_id", how="left")
        .join(F.broadcast(merch), on="merchant_id", how="left")
        .withColumn(
            "divergence_amount_brl",
            F.round(F.coalesce(F.col("net_amount") - F.col("settled_net_amount"), F.lit(0.0)), 2),
        )
        .withColumn(
            "status_conciliacao",
            F.when(
                (F.col("gateway_status") == "CHARGEBACK") & F.col("settlement_id").isNull(),
                F.lit("CHARGEBACK_SEM_LIQUIDACAO"),
            )
            .when(F.col("settlement_id").isNull(), F.lit("ORFAO_GATEWAY"))
            .when(F.abs(F.col("divergence_amount_brl")) > 0.01, F.lit("DIVERGENCIA_VALOR"))
            .when(
                F.col("settlement_date") > F.col("transaction_date"),
                F.lit("CONCILIADO_LIQUIDACAO_TARDIA"),
            )
            .otherwise(F.lit("CONCILIADO")),
        )
    )

    # 3. Two-stage Salted Aggregation eliminating MERCHANT_MEGA_001 (60%) straggler task
    salted_partial = (
        reconciled.withColumn(
            "_salt", F.floor(F.rand(seed=42) * F.lit(SALT_BUCKETS)).cast("int")
        )
        .groupBy("merchant_id", "product_type", "person_type", "_salt")
        .agg(
            F.count("*").alias("partial_tx_count"),
            F.sum("gross_amount").alias("partial_gross_brl"),
            F.sum(F.abs(F.col("divergence_amount_brl"))).alias("partial_divergence_brl"),
        )
    )

    merchant_agg = salted_partial.groupBy("merchant_id", "product_type", "person_type").agg(
        F.sum("partial_tx_count").alias("tx_count"),
        F.round(F.sum("partial_gross_brl"), 2).alias("total_gross_brl"),
        F.round(F.sum("partial_divergence_brl"), 2).alias("total_divergence_brl"),
    )

    print("=== OPTIMIZED PHYSICAL PLAN ===")
    merchant_agg.explain(mode="formatted")

    out_path = f"{args.staging_bucket}/dataproc/lab_optimized/{part}"
    # 4. Small-files prevention: coalesce(8) + maxRecordsPerFile cap
    (
        reconciled.select(
            "transaction_id",
            "merchant_id",
            "product_type",
            "transaction_date",
            "gross_amount",
            "net_amount",
            "settled_net_amount",
            "divergence_amount_brl",
            "status_conciliacao",
        )
        .coalesce(8)
        .write.mode("overwrite")
        .option("maxRecordsPerFile", 750000)
        .parquet(out_path)
    )

    agg_rows = merchant_agg.count()
    status_summary = {
        row["status_conciliacao"]: row["cnt"]
        for row in reconciled.groupBy("status_conciliacao").agg(F.count("*").alias("cnt")).collect()
    }
    elapsed = round(time.perf_counter() - t0, 2)
    print(
        "OPTIMIZED_METRICS_JSON="
        + json.dumps(
            {
                "mode": "optimized",
                "elapsed_seconds": elapsed,
                "merchant_product_groups": agg_rows,
                "output_path": out_path,
                "aqe_enabled": True,
                "broadcast_enabled": True,
                "salting_buckets": SALT_BUCKETS,
                "target_output_partitions": 8,
                "status_summary": status_summary,
            }
        )
    )
    spark.stop()


if __name__ == "__main__":
    main()
