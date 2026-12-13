"""Databricks App (Streamlit) — Financial Reconciliation & Divergence Explorer."""

from __future__ import annotations

import os

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

CATALOG = os.getenv("TARGET_CATALOG", "conciliacao_catalog")
SCHEMA = os.getenv("TARGET_SCHEMA", "gold")

st.set_page_config(
    page_title="Conciliacao Financeira — Auditoria",
    page_icon="💳",
    layout="wide",
)


@st.cache_resource
def get_connection():
    """Create cached SQL Warehouse connection using Databricks Apps SDK Config()."""
    cfg = Config()
    warehouse_id = os.getenv("DATABRICKS_WAREHOUSE_ID")
    return sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{warehouse_id}",
        credentials_provider=lambda: cfg.authenticate,
    )


@st.cache_data(ttl=120)
def query_df(query: str) -> pd.DataFrame:
    conn = get_connection()
    with conn.cursor() as cursor:
        cursor.execute(query)
        rows = cursor.fetchall()
        cols = [desc[0] for desc in cursor.description]
    return pd.DataFrame(rows, columns=cols)


st.title("💳 Plataforma de Conciliação Financeira — Auditoria de Divergências")
st.caption(
    f"Unity Catalog (`{CATALOG}.{SCHEMA}`) • Lakeflow SDP • Mascaramento LGPD/PCI Ativo"
)

try:
    summary = query_df(
        f"""
        SELECT
          transaction_date,
          product_type,
          merchant_id,
          acquirer_id,
          status_conciliacao,
          tx_count,
          total_gross_brl,
          total_expected_net_brl,
          total_settled_net_brl,
          total_divergence_brl
        FROM `{CATALOG}`.`{SCHEMA}`.gold_divergences_summary
        """
    )
except Exception as exc:  # noqa: BLE001
    st.error(f"Erro ao consultar Unity Catalog: {exc}")
    st.stop()

with st.sidebar:
    st.header("Filtros de Auditoria")
    products = sorted(summary["product_type"].dropna().unique().tolist())
    statuses = sorted(summary["status_conciliacao"].dropna().unique().tolist())
    dates = sorted(summary["transaction_date"].dropna().astype(str).unique().tolist())

    sel_products = st.multiselect("Modalidade / Produto", products, default=products)
    sel_statuses = st.multiselect("Status de Conciliação", statuses, default=statuses)
    sel_dates = st.multiselect("Data da Transação", dates, default=dates)
    merchant_filter = st.text_input("Filtrar Merchant (ex.: MERCHANT_MEGA_001)", value="")

filtered = summary[
    summary["product_type"].isin(sel_products)
    & summary["status_conciliacao"].isin(sel_statuses)
    & summary["transaction_date"].astype(str).isin(sel_dates)
]
if merchant_filter.strip():
    filtered = filtered[
        filtered["merchant_id"].str.contains(merchant_filter.strip(), case=False, na=False)
    ]

total_tx = int(filtered["tx_count"].sum())
reconciled_tx = int(
    filtered[filtered["status_conciliacao"].str.startswith("CONCILIADO")]["tx_count"].sum()
)
recon_rate = (reconciled_tx / total_tx * 100.0) if total_tx else 0.0
total_gross = float(filtered["total_gross_brl"].sum())
total_div = float(filtered["total_divergence_brl"].sum())

c1, c2, c3, c4 = st.columns(4)
c1.metric("Transações Analisadas", f"{total_tx:,}")
c2.metric("Volume Bruto (BRL)", f"R$ {total_gross:,.2f}")
c3.metric("Taxa de Conciliação", f"{recon_rate:.2f}%")
c4.metric("Divergência Financeira (BRL)", f"R$ {total_div:,.2f}")

st.subheader("Distribuição por Status de Conciliação")
by_status = (
    filtered.groupby("status_conciliacao", as_index=False)
    .agg(tx_count=("tx_count", "sum"), total_divergence_brl=("total_divergence_brl", "sum"))
    .sort_values("tx_count", ascending=False)
)
st.bar_chart(by_status.set_index("status_conciliacao")["tx_count"])

st.subheader("Top Divergências por Merchant e Produto")
div_only = filtered[filtered["status_conciliacao"] != "CONCILIADO"].sort_values(
    "total_divergence_brl", ascending=False
)
st.dataframe(div_only.head(200), use_container_width=True)

csv_bytes = div_only.to_csv(index=False).encode("utf-8")
st.download_button(
    label="⬇️ Exportar Relatório de Auditoria (CSV)",
    data=csv_bytes,
    file_name="relatorio_divergencias_conciliacao.csv",
    mime="text/csv",
)

st.subheader("Amostra de Transações com Mascaramento LGPD/PCI (Unity Catalog)")
sample_masked = query_df(
    f"""
    SELECT
      transaction_id,
      merchant_id,
      product_type,
      transaction_date,
      gross_amount,
      expected_net_amount,
      settled_net_amount,
      divergence_amount_brl,
      status_conciliacao,
      customer_document_hash,
      card_pan_masked
    FROM `{CATALOG}`.`{SCHEMA}`.vw_reconciliation_masked
    WHERE status_conciliacao IN ('DIVERGENCIA_VALOR', 'ORFAO_GATEWAY', 'CHARGEBACK_SEM_LIQUIDACAO')
    LIMIT 25
    """
)
st.dataframe(sample_masked, use_container_width=True)
