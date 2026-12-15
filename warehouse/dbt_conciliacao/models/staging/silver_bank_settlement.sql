{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='settlement_id',
    partition_by={'field': 'transaction_date', 'data_type': 'date'},
    cluster_by=['merchant_id', 'product_type', 'settlement_status']
  )
}}

SELECT
  TRIM(settlement_id) AS settlement_id,
  TRIM(transaction_id) AS transaction_id,
  TRIM(UPPER(merchant_id)) AS merchant_id,
  TRIM(UPPER(acquirer_id)) AS acquirer_id,
  TRIM(UPPER(product_type)) AS product_type,
  ROUND(CAST(settled_gross_amount AS NUMERIC), 2) AS settled_gross_amount,
  ROUND(CAST(settled_mdr_fee AS NUMERIC), 2) AS settled_mdr_fee,
  ROUND(CAST(settled_net_amount AS NUMERIC), 2) AS settled_net_amount,
  settlement_date,
  transaction_date,
  DATE_DIFF(settlement_date, transaction_date, DAY) AS settlement_delay_days,
  TRIM(UPPER(settlement_status)) AS settlement_status,
  TRIM(merchant_bank_account) AS merchant_bank_account,
  ingestion_date,
  CURRENT_TIMESTAMP() AS processed_at
FROM {{ source('bronze', 'bank_settlement') }}
WHERE settled_gross_amount >= 0.01
  AND transaction_date <= CURRENT_DATE()
{% if is_incremental() %}
  AND transaction_date >= (
    SELECT COALESCE(DATE_SUB(MAX(transaction_date), INTERVAL 3 DAY), DATE '2000-01-01')
    FROM {{ this }}
  )
{% endif %}
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY TRIM(settlement_id)
  ORDER BY settlement_date DESC
) = 1
