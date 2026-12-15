{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='transaction_id',
    partition_by={'field': 'transaction_date', 'data_type': 'date'},
    cluster_by=['merchant_id', 'product_type', 'gateway_status']
  )
}}

SELECT
  TRIM(event_id) AS event_id,
  TRIM(transaction_id) AS transaction_id,
  TRIM(order_id) AS order_id,
  TRIM(UPPER(merchant_id)) AS merchant_id,
  TRIM(UPPER(acquirer_id)) AS acquirer_id,
  TRIM(UPPER(product_type)) AS product_type,
  CAST(installments AS INT64) AS installments,
  ROUND(CAST(gross_amount AS NUMERIC), 2) AS gross_amount,
  CAST(mdr_rate_applied AS FLOAT64) AS mdr_rate_applied,
  ROUND(CAST(mdr_fee_amount AS NUMERIC), 2) AS mdr_fee_amount,
  ROUND(CAST(net_amount AS NUMERIC), 2) AS net_amount,
  TRIM(UPPER(currency)) AS currency,
  TRIM(UPPER(gateway_status)) AS gateway_status,
  TRIM(customer_document_hash) AS customer_document_hash,
  NULLIF(TRIM(card_pan_masked), '') AS card_pan_masked,
  TIMESTAMP(transaction_ts) AS transaction_ts,
  transaction_date,
  ingestion_date,
  CURRENT_TIMESTAMP() AS processed_at
FROM {{ source('bronze', 'gateway_events') }}
WHERE gross_amount >= 0.01
  AND transaction_date <= CURRENT_DATE()
  AND UPPER(TRIM(product_type)) IN ('PIX', 'CREDITO_AVISTA', 'CREDITO_PARCELADO', 'DEBITO', 'BOLETO')
{% if is_incremental() %}
  AND transaction_date >= (
    SELECT COALESCE(DATE_SUB(MAX(transaction_date), INTERVAL 3 DAY), DATE '2000-01-01')
    FROM {{ this }}
  )
{% endif %}
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY TRIM(transaction_id)
  ORDER BY TIMESTAMP(transaction_ts) ASC, TRIM(event_id) ASC
) = 1
