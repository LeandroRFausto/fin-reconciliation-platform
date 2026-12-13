-- Unity Catalog Setup: Catalog, Medallion Schemas, Landing Volume & PII Column Masking Functions
CREATE CATALOG IF NOT EXISTS conciliacao_catalog
COMMENT 'Plataforma de Conciliacao Financeira & Pagamentos (Lakehouse Databricks)';

CREATE SCHEMA IF NOT EXISTS conciliacao_catalog.bronze
COMMENT 'Camada Bronze: landing Volume e ingestao bruta';

CREATE SCHEMA IF NOT EXISTS conciliacao_catalog.silver
COMMENT 'Camada Silver: limpeza, deduplicacao e regras de qualidade (SDP Expectations)';

CREATE SCHEMA IF NOT EXISTS conciliacao_catalog.gold
COMMENT 'Camada Gold: motor de conciliacao financeira, divergencias e auditoria';

CREATE VOLUME IF NOT EXISTS conciliacao_catalog.bronze.landing_raw
COMMENT 'Volume gerenciado para arquivos Parquet sincronizados do GCS Raw (Bridge FinOps)';

-- LGPD PII Column Masking Function for customer_document_hash
CREATE OR REPLACE FUNCTION conciliacao_catalog.gold.mask_pii_doc(doc_val STRING)
RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('finance_pii_readers') THEN doc_val
  WHEN doc_val IS NULL THEN NULL
  ELSE CONCAT('***MASKED_', RIGHT(doc_val, 4))
END;

-- PCI Column Masking Function for card_pan_masked
CREATE OR REPLACE FUNCTION conciliacao_catalog.gold.mask_card_pan(pan_val STRING)
RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('finance_pii_readers') THEN pan_val
  WHEN pan_val IS NULL THEN NULL
  ELSE CONCAT('******-PCI-', RIGHT(pan_val, 4))
END;
