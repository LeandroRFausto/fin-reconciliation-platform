-- Singular Accounting Test: Double-Entry Invariant (Partida Dobrada)
-- Every CONCILIADO / CONCILIADO_LIQUIDACAO_TARDIA transaction must satisfy:
-- ABS((gross_amount - mdr_fee_amount) - settled_net_amount) <= 0.01
SELECT
  transaction_id,
  transaction_date,
  status_conciliacao,
  gross_amount,
  mdr_fee_amount,
  settled_net_amount,
  ABS((gross_amount - mdr_fee_amount) - settled_net_amount) AS accounting_diff
FROM {{ ref('fct_transacoes_conciliadas') }}
WHERE status_conciliacao IN ('CONCILIADO', 'CONCILIADO_LIQUIDACAO_TARDIA')
  AND (
    settled_net_amount IS NULL
    OR ABS((gross_amount - mdr_fee_amount) - settled_net_amount) > NUMERIC '0.01'
  )
