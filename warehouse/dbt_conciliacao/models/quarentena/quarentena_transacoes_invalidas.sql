{{
  config(
    materialized='table',
    partition_by={'field': 'ingestion_date', 'data_type': 'date'},
    cluster_by=['rejection_reason', 'merchant_id']
  )
}}

WITH ranked AS (
  SELECT
    event_id,
    transaction_id,
    order_id,
    merchant_id,
    product_type,
    gross_amount,
    transaction_date,
    ingestion_date,
    ROW_NUMBER() OVER (
      PARTITION BY TRIM(transaction_id)
      ORDER BY TIMESTAMP(transaction_ts) ASC, TRIM(event_id) ASC
    ) AS rn
  FROM {{ source('bronze', 'gateway_events') }}
)

SELECT
  event_id,
  transaction_id,
  order_id,
  merchant_id,
  product_type,
  gross_amount,
  transaction_date,
  ingestion_date,
  CASE
    WHEN gross_amount < 0.01 THEN 'NEGATIVE_OR_ZERO_AMOUNT'
    WHEN transaction_date > CURRENT_DATE() THEN 'FUTURE_DATE_VIOLATION'
    WHEN UPPER(TRIM(product_type)) NOT IN ('PIX', 'CREDITO_AVISTA', 'CREDITO_PARCELADO', 'DEBITO', 'BOLETO')
      THEN 'INVALID_PRODUCT_TYPE'
    WHEN rn > 1 THEN 'DUPLICATE_WEBHOOK'
    ELSE 'UNKNOWN_VIOLATION'
  END AS rejection_reason,
  CURRENT_TIMESTAMP() AS processed_at
FROM ranked
WHERE gross_amount < 0.01
  OR transaction_date > CURRENT_DATE()
  OR UPPER(TRIM(product_type)) NOT IN ('PIX', 'CREDITO_AVISTA', 'CREDITO_PARCELADO', 'DEBITO', 'BOLETO')
  OR rn > 1
