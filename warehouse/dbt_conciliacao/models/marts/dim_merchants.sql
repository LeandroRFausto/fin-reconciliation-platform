{{
  config(
    materialized='table',
    cluster_by=['merchant_id', 'person_type']
  )
}}

SELECT
  TO_HEX(SHA256(merchant_id)) AS merchant_sk,
  merchant_id,
  person_type,
  document_number,
  legal_name,
  merchant_bank_account,
  is_mega_marketplace,
  updated_at,
  ingestion_date
FROM {{ ref('int_merchants_pf_pj_dedup') }}
