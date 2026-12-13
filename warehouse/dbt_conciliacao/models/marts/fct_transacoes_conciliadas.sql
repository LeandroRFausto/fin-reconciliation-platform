{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='transaction_id',
    partition_by={'field': 'transaction_date', 'data_type': 'date'},
    cluster_by=['merchant_id', 'product_type', 'status_conciliacao']
  )
}}

SELECT
  transaction_id,
  event_id,
  order_id,
  TO_HEX(SHA256(merchant_id)) AS merchant_sk,
  merchant_id,
  person_type,
  is_mega_marketplace,
  TO_HEX(SHA256(acquirer_id)) AS acquirer_sk,
  acquirer_id,
  product_type,
  installments,
  transaction_ts,
  transaction_date,
  competencia_mes,
  settlement_id,
  settlement_date,
  settlement_delay_days,
  gross_amount,
  mdr_rate_applied,
  expected_mdr_rate_scd2,
  mdr_rate_delta,
  mdr_fee_amount,
  expected_net_amount,
  settled_gross_amount,
  settled_mdr_fee,
  settled_net_amount,
  erp_expected_gross_amount,
  erp_order_status,
  gateway_status,
  settlement_status,
  divergence_amount_brl,
  status_conciliacao,
  customer_document_hash,
  card_pan_masked,
  merchant_bank_account,
  ingestion_date
FROM {{ ref('int_transacoes_enriquecidas') }}
{% if is_incremental() %}
WHERE transaction_date >= (
  SELECT COALESCE(DATE_SUB(MAX(transaction_date), INTERVAL 3 DAY), DATE '2000-01-01')
  FROM {{ this }}
)
{% endif %}
