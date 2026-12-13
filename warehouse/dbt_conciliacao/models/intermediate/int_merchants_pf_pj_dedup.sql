{{
  config(
    materialized='table',
    cluster_by=['merchant_id', 'person_type']
  )
}}

WITH ranked_merchants AS (
  SELECT
    TRIM(UPPER(merchant_id)) AS merchant_id,
    TRIM(UPPER(person_type)) AS person_type,
    TRIM(document_number) AS document_number,
    TRIM(legal_name) AS legal_name,
    TRIM(merchant_bank_account) AS merchant_bank_account,
    COALESCE(is_mega_marketplace, FALSE) AS is_mega_marketplace,
    TIMESTAMP(updated_at) AS updated_at,
    ingestion_date,
    ROW_NUMBER() OVER (
      PARTITION BY TRIM(document_number)
      ORDER BY TIMESTAMP(updated_at) DESC, TRIM(merchant_id) ASC
    ) AS rn
  FROM {{ source('bronze', 'merchants_raw') }}
)

SELECT
  merchant_id,
  person_type,
  document_number,
  legal_name,
  merchant_bank_account,
  is_mega_marketplace,
  updated_at,
  ingestion_date
FROM ranked_merchants
WHERE rn = 1
