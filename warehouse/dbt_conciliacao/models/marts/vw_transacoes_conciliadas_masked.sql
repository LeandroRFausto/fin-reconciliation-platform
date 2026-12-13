{{
  config(materialized='view')
}}

-- Governed Masking View for BI/Analytics consumers (LGPD/PCI dynamic masking)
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
  CONCAT('***MASKED_', RIGHT(customer_document_hash, 4)) AS customer_document_hash,
  IF(card_pan_masked IS NULL, NULL, CONCAT('******-PCI-', RIGHT(card_pan_masked, 4))) AS card_pan_masked,
  CONCAT('SHA256:', LEFT(TO_HEX(SHA256(merchant_bank_account)), 12)) AS merchant_bank_account_masked
FROM {{ ref('fct_transacoes_conciliadas') }}
