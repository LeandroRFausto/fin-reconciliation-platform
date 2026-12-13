-- Singular Data Reliability Gate: Volumetric & Financial Parity across Medallion Layers
-- Ensures Bronze Gateway == Gold Fact + Quarentena (zero silent record drops or duplication)
WITH counts AS (
  SELECT
    (SELECT COUNT(*) FROM {{ source('bronze', 'gateway_events') }}) AS bronze_rows,
    (SELECT COUNT(*) FROM {{ ref('fct_transacoes_conciliadas') }}) AS gold_rows,
    (SELECT COUNT(*) FROM {{ source('quarentena', 'quarentena_transacoes_invalidas') }}) AS quarentena_rows,
    (SELECT ROUND(SUM(CAST(gross_amount AS NUMERIC)), 2) FROM {{ source('silver', 'silver_gateway_events') }}) AS silver_gross,
    (SELECT ROUND(SUM(gross_amount), 2) FROM {{ ref('fct_transacoes_conciliadas') }}) AS gold_gross
)

SELECT
  bronze_rows,
  gold_rows,
  quarentena_rows,
  bronze_rows - (gold_rows + quarentena_rows) AS row_delta,
  silver_gross,
  gold_gross,
  ABS(silver_gross - gold_gross) AS gross_delta_brl
FROM counts
WHERE bronze_rows != (gold_rows + quarentena_rows)
   OR ABS(silver_gross - gold_gross) > NUMERIC '0.01'
