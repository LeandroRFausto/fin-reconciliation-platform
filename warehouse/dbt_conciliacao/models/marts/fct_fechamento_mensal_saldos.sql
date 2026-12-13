{{
  config(
    materialized='table',
    partition_by={'field': 'transaction_date', 'data_type': 'date'},
    cluster_by=['competencia_mes', 'product_type', 'acquirer_id']
  )
}}

WITH daily_balances AS (
  SELECT
    f.competencia_mes,
    f.transaction_date,
    c.is_month_end,
    c.is_month_start,
    f.product_type,
    f.acquirer_id,
    COUNT(*) AS total_tx,
    COUNTIF(f.status_conciliacao IN ('CONCILIADO', 'CONCILIADO_LIQUIDACAO_TARDIA')) AS reconciled_tx,
    COUNTIF(f.status_conciliacao = 'DIVERGENCIA_VALOR') AS divergent_tx,
    COUNTIF(f.status_conciliacao = 'ORFAO_GATEWAY') AS orphan_tx,
    COUNTIF(f.status_conciliacao = 'CHARGEBACK_SEM_LIQUIDACAO') AS chargeback_tx,
    ROUND(SUM(f.gross_amount), 2) AS daily_gross_brl,
    ROUND(SUM(f.mdr_fee_amount), 2) AS daily_mdr_fee_brl,
    ROUND(SUM(f.expected_net_amount), 2) AS daily_expected_net_brl,
    ROUND(SUM(COALESCE(f.settled_net_amount, NUMERIC '0')), 2) AS daily_settled_net_brl,
    ROUND(SUM(ABS(f.divergence_amount_brl)), 2) AS daily_divergence_brl
  FROM {{ ref('fct_transacoes_conciliadas') }} AS f
  INNER JOIN {{ ref('dim_calendario') }} AS c
    ON f.transaction_date = c.calendar_date
  GROUP BY
    f.competencia_mes,
    f.transaction_date,
    c.is_month_end,
    c.is_month_start,
    f.product_type,
    f.acquirer_id
)

SELECT
  competencia_mes,
  transaction_date,
  is_month_end,
  is_month_start,
  product_type,
  acquirer_id,
  total_tx,
  reconciled_tx,
  ROUND(SAFE_DIVIDE(reconciled_tx, total_tx) * 100, 2) AS reconciliation_rate_pct,
  divergent_tx,
  orphan_tx,
  chargeback_tx,
  daily_gross_brl,
  daily_mdr_fee_brl,
  daily_expected_net_brl,
  daily_settled_net_brl,
  daily_divergence_brl,
  -- Arrasto diario (saldo acumulado dentro da competencia mensal)
  ROUND(
    SUM(daily_gross_brl) OVER (
      PARTITION BY competencia_mes, product_type, acquirer_id
      ORDER BY transaction_date
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ),
    2
  ) AS mtd_cumulative_gross_brl,
  ROUND(
    SUM(daily_settled_net_brl) OVER (
      PARTITION BY competencia_mes, product_type, acquirer_id
      ORDER BY transaction_date
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ),
    2
  ) AS mtd_cumulative_settled_net_brl
FROM daily_balances
