{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id',
    partition_by={'field': 'order_date', 'data_type': 'date'},
    cluster_by=['merchant_id', 'product_type', 'order_status']
  )
}}

SELECT
  TRIM(order_id) AS order_id,
  TRIM(transaction_id) AS transaction_id,
  TRIM(UPPER(merchant_id)) AS merchant_id,
  TRIM(UPPER(product_type)) AS product_type,
  ROUND(CAST(expected_gross_amount AS NUMERIC), 2) AS expected_gross_amount,
  TRIM(UPPER(order_status)) AS order_status,
  order_date,
  ingestion_date,
  CURRENT_TIMESTAMP() AS processed_at
FROM {{ source('bronze', 'erp_orders') }}
WHERE expected_gross_amount >= 0.01
  AND order_date <= CURRENT_DATE()
{% if is_incremental() %}
  AND order_date >= (
    SELECT COALESCE(DATE_SUB(MAX(order_date), INTERVAL 3 DAY), DATE '2000-01-01')
    FROM {{ this }}
  )
{% endif %}
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY TRIM(order_id)
  ORDER BY order_date DESC
) = 1
