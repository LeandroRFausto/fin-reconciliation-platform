"""Lakeflow Spark Declarative Pipeline (SDP) for Financial Reconciliation.

100% native Spark SQL / DataFrame expressions (zero Python UDFs in hot path).
Reads synced Parquet files from Unity Catalog Volume, enforces Expectations,
deduplicates webhook duplicates, and builds the 3-way reconciliation Gold ledger.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

VOLUME_ROOT = spark.conf.get(  # noqa: F821
    "volume_root", "/Volumes/conciliacao_catalog/bronze/landing_raw"
)


@dp.materialized_view(
    name="bronze_gateway_events",
    comment="Raw gateway events read from Unity Catalog Volume",
    cluster_by=["transaction_date", "merchant_id"],
)
def bronze_gateway_events():
    return spark.read.parquet(f"{VOLUME_ROOT}/gateway_events/")  # noqa: F821


@dp.materialized_view(
    name="bronze_bank_settlement",
    comment="Raw bank settlement records read from Unity Catalog Volume",
    cluster_by=["transaction_date", "merchant_id"],
)
def bronze_bank_settlement():
    return spark.read.parquet(f"{VOLUME_ROOT}/bank_settlement/")  # noqa: F821


@dp.materialized_view(
    name="bronze_erp_orders",
    comment="Raw ERP order ledger read from Unity Catalog Volume",
    cluster_by=["order_date", "merchant_id"],
)
def bronze_erp_orders():
    return spark.read.parquet(f"{VOLUME_ROOT}/erp_orders/")  # noqa: F821


@dp.materialized_view(
    name="silver_gateway_valid",
    comment="Contract-validated and deduplicated gateway events",
    cluster_by=["transaction_date", "merchant_id", "product_type"],
)
@dp.expect_all_or_drop(
    {
        "valid_gross_amount": "gross_amount >= 0.01",
        "valid_product_type": (
            "product_type IN ('PIX','CREDITO_AVISTA','CREDITO_PARCELADO','DEBITO','BOLETO')"
        ),
        "no_future_transaction_date": "transaction_date <= DATE '2026-12-03'",
        "non_null_transaction_id": "transaction_id IS NOT NULL",
    }
)
def silver_gateway_valid():
    df = spark.read.table("bronze_gateway_events")  # noqa: F821
    dedup_win = Window.partitionBy("transaction_id").orderBy(F.col("transaction_ts").asc())
    return (
        df.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


@dp.materialized_view(
    name="gold_reconciliation_ledger",
    comment="3-way financial reconciliation ledger (Gateway x Bank Settlement x ERP)",
    cluster_by=["transaction_date", "status_conciliacao", "merchant_id"],
)
@dp.expect(
    "reconciled_double_entry_balance",
    "status_conciliacao != 'CONCILIADO' "
    "OR ABS((gross_amount - mdr_fee_amount) - settled_net_amount) <= 0.01",
)
def gold_reconciliation_ledger():
    gw = spark.read.table("silver_gateway_valid").alias("gw")  # noqa: F821
    stl = spark.read.table("bronze_bank_settlement").alias("stl")  # noqa: F821
    erp = spark.read.table("bronze_erp_orders").alias("erp")  # noqa: F821

    erp_sel = erp.select("transaction_id", "expected_gross_amount", "order_status")
    joined = gw.join(stl, on="transaction_id", how="left").join(
        erp_sel, on="transaction_id", how="left"
    )

    is_chargeback_unsettled = (F.col("gw.gateway_status") == "CHARGEBACK") & F.col(
        "stl.settlement_id"
    ).isNull()
    is_gateway_orphan = F.col("stl.settlement_id").isNull() & (~is_chargeback_unsettled)

    # Defensive two-sided COALESCE: handles ORFAO_GATEWAY (+net), future ORFAO_BANCO (-settled),
    # and signed DIVERGENCIA_VALOR without silent NULL masking
    divergence_brl = F.when(is_chargeback_unsettled, F.lit(0.0)).otherwise(
        F.round(
            F.coalesce(F.col("gw.net_amount"), F.lit(0.0))
            - F.coalesce(F.col("stl.settled_net_amount"), F.lit(0.0)),
            2,
        )
    )

    status_expr = (
        F.when(is_chargeback_unsettled, F.lit("CHARGEBACK_SEM_LIQUIDACAO"))
        .when(is_gateway_orphan, F.lit("ORFAO_GATEWAY"))
        .when(F.abs(divergence_brl) > 0.01, F.lit("DIVERGENCIA_VALOR"))
        .when(
            F.col("stl.settlement_date") > F.col("gw.transaction_date"),
            F.lit("CONCILIADO_LIQUIDACAO_TARDIA"),
        )
        .otherwise(F.lit("CONCILIADO"))
    )

    return joined.select(
        F.col("gw.transaction_id"),
        F.col("gw.order_id"),
        F.col("gw.merchant_id"),
        F.col("gw.acquirer_id"),
        F.col("gw.product_type"),
        F.col("gw.transaction_date"),
        F.col("stl.settlement_date"),
        F.col("gw.gross_amount"),
        F.col("gw.mdr_rate_applied"),
        F.col("gw.mdr_fee_amount"),
        F.col("gw.net_amount").alias("expected_net_amount"),
        F.col("stl.settled_net_amount"),
        F.col("expected_gross_amount").alias("erp_expected_gross_amount"),
        divergence_brl.alias("divergence_amount_brl"),
        status_expr.alias("status_conciliacao"),
        F.col("gw.customer_document_hash"),
        F.col("gw.card_pan_masked"),
        F.col("gw.ingestion_date"),
    )


@dp.materialized_view(
    name="gold_divergences_summary",
    comment="Aggregated reconciliation summary by date, product, merchant and status for BI/App",
    cluster_by=["transaction_date", "status_conciliacao"],
)
def gold_divergences_summary():
    ledger = spark.read.table("gold_reconciliation_ledger")  # noqa: F821
    return ledger.groupBy(
        "transaction_date", "product_type", "merchant_id", "acquirer_id", "status_conciliacao"
    ).agg(
        F.count("*").alias("tx_count"),
        F.round(F.sum("gross_amount"), 2).alias("total_gross_brl"),
        F.round(F.sum("expected_net_amount"), 2).alias("total_expected_net_brl"),
        F.round(F.sum(F.coalesce(F.col("settled_net_amount"), F.lit(0.0))), 2).alias(
            "total_settled_net_brl"
        ),
        F.round(F.sum(F.abs(F.col("divergence_amount_brl"))), 2).alias("total_divergence_brl"),
    )
