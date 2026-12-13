-- Apply Unity Catalog PII/PCI Masking via governed view & verify reconciliation audit totals
CREATE OR REPLACE VIEW IDENTIFIER(:catalog || '.' || :schema || '.vw_reconciliation_masked') AS
SELECT
  transaction_id,
  order_id,
  merchant_id,
  acquirer_id,
  product_type,
  transaction_date,
  settlement_date,
  gross_amount,
  mdr_rate_applied,
  mdr_fee_amount,
  expected_net_amount,
  settled_net_amount,
  divergence_amount_brl,
  status_conciliacao,
  conciliacao_catalog.gold.mask_pii_doc(customer_document_hash) AS customer_document_hash,
  conciliacao_catalog.gold.mask_card_pan(card_pan_masked) AS card_pan_masked,
  ingestion_date
FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_reconciliation_ledger');

SELECT
  status_conciliacao,
  COUNT(*) AS tx_count,
  ROUND(SUM(gross_amount), 2) AS total_gross_brl,
  ROUND(SUM(ABS(divergence_amount_brl)), 2) AS total_divergence_brl
FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_reconciliation_ledger')
GROUP BY status_conciliacao
ORDER BY tx_count DESC;
