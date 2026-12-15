{{
  config(
    materialized='table',
    partition_by={'field': 'transaction_date', 'data_type': 'date'},
    cluster_by=['merchant_id', 'product_type', 'status_conciliacao']
  )
}}

WITH gw AS (
  SELECT
    event_id,
    transaction_id,
    order_id,
    merchant_id,
    acquirer_id,
    product_type,
    installments,
    gross_amount,
    mdr_rate_applied,
    mdr_fee_amount,
    net_amount,
    currency,
    gateway_status,
    customer_document_hash,
    card_pan_masked,
    transaction_ts,
    transaction_date,
    ingestion_date
  FROM {{ source('silver', 'silver_gateway_events') }}
),

stl AS (
  SELECT
    settlement_id,
    transaction_id,
    settled_gross_amount,
    settled_mdr_fee,
    settled_net_amount,
    settlement_date,
    settlement_delay_days,
    settlement_status,
    merchant_bank_account
  FROM {{ source('silver', 'silver_bank_settlement') }}
),

erp AS (
  SELECT
    order_id,
    expected_gross_amount,
    order_status
  FROM {{ source('silver', 'silver_erp_orders') }}
),

mdr AS (
  SELECT
    acquirer_id,
    product_type,
    mdr_rate AS expected_mdr_rate_scd2,
    effective_from,
    effective_to
  FROM {{ ref('dim_taxas_mdr_snapshot') }}
  WHERE dbt_valid_to IS NULL
),

merch AS (
  SELECT
    merchant_id,
    person_type,
    merchant_bank_account AS registered_bank_account,
    is_mega_marketplace
  FROM {{ ref('int_merchants_pf_pj_dedup') }}
),

enriched AS (
  SELECT
    gw.transaction_id,
    gw.event_id,
    gw.order_id,
    gw.merchant_id,
    merch.person_type,
    merch.is_mega_marketplace,
    gw.acquirer_id,
    gw.product_type,
    gw.installments,
    gw.transaction_ts,
    gw.transaction_date,
    FORMAT_DATE('%Y-%m', gw.transaction_date) AS competencia_mes,
    stl.settlement_id,
    stl.settlement_date,
    COALESCE(stl.settlement_delay_days, 0) AS settlement_delay_days,
    gw.gross_amount,
    gw.mdr_rate_applied,
    mdr.expected_mdr_rate_scd2,
    gw.mdr_fee_amount,
    gw.net_amount AS expected_net_amount,
    stl.settled_gross_amount,
    stl.settled_mdr_fee,
    stl.settled_net_amount,
    erp.expected_gross_amount AS erp_expected_gross_amount,
    erp.order_status AS erp_order_status,
    gw.gateway_status,
    stl.settlement_status,
    gw.customer_document_hash,
    gw.card_pan_masked,
    COALESCE(stl.merchant_bank_account, merch.registered_bank_account) AS merchant_bank_account,
    CASE
      -- Chargeback estornado antes da liquidacao: sem expectativa de repasse bancario
      WHEN gw.gateway_status = 'CHARGEBACK' AND stl.settlement_id IS NULL
        THEN NUMERIC '0'
      -- Formula defensiva (COALESCE nos dois lados): cobre ORFAO_GATEWAY (+net),
      -- futuro ORFAO_BANCO (-settled) e DIVERGENCIA_VALOR com sinal preservado
      ELSE ROUND(
        COALESCE(gw.net_amount, NUMERIC '0') - COALESCE(stl.settled_net_amount, NUMERIC '0'),
        2
      )
    END AS divergence_amount_brl,
    LAG(gw.mdr_rate_applied) OVER (
      PARTITION BY gw.merchant_id, gw.product_type
      ORDER BY gw.transaction_ts
    ) AS prev_mdr_rate_applied,
    CASE
      WHEN gw.gateway_status = 'CHARGEBACK' AND stl.settlement_id IS NULL
        THEN 'CHARGEBACK_SEM_LIQUIDACAO'
      WHEN stl.settlement_id IS NULL
        THEN 'ORFAO_GATEWAY'
      WHEN ABS(COALESCE(gw.net_amount - stl.settled_net_amount, NUMERIC '0')) > NUMERIC '0.01'
        THEN 'DIVERGENCIA_VALOR'
      WHEN stl.settlement_date > gw.transaction_date
        THEN 'CONCILIADO_LIQUIDACAO_TARDIA'
      ELSE 'CONCILIADO'
    END AS status_conciliacao,
    gw.ingestion_date
  FROM gw
  LEFT JOIN stl
    ON gw.transaction_id = stl.transaction_id
  LEFT JOIN erp
    ON gw.order_id = erp.order_id
  LEFT JOIN mdr
    ON gw.acquirer_id = mdr.acquirer_id
   AND gw.product_type = mdr.product_type
   AND gw.transaction_date BETWEEN mdr.effective_from AND mdr.effective_to
  LEFT JOIN merch
    ON gw.merchant_id = merch.merchant_id
)

SELECT
  *,
  ROUND(ABS(mdr_rate_applied - COALESCE(prev_mdr_rate_applied, mdr_rate_applied)), 4) AS mdr_rate_delta
FROM enriched
