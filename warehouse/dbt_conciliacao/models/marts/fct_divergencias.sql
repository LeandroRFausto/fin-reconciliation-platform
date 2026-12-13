{{
  config(
    materialized='table',
    partition_by={'field': 'transaction_date', 'data_type': 'date'},
    cluster_by=['status_conciliacao', 'merchant_id', 'product_type']
  )
}}

SELECT
  transaction_id,
  order_id,
  merchant_id,
  acquirer_id,
  product_type,
  transaction_date,
  competencia_mes,
  settlement_date,
  gross_amount,
  mdr_rate_applied,
  expected_mdr_rate_scd2,
  expected_net_amount,
  settled_net_amount,
  divergence_amount_brl,
  status_conciliacao,
  gateway_status,
  erp_order_status
FROM {{ ref('fct_transacoes_conciliadas') }}
WHERE status_conciliacao IN (
  'DIVERGENCIA_VALOR',
  'ORFAO_GATEWAY',
  'CHARGEBACK_SEM_LIQUIDACAO'
)
