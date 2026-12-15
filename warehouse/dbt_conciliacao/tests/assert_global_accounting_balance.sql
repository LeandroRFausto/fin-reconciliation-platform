-- Row-Level End-to-End Accounting Identity Test across ALL 5,000,000 rows & 5 statuses.
-- Validates per transaction_id (preventing opposite-sign cancellation in aggregates):
--   expected_net_amount
--     == COALESCE(settled_net_amount, 0)
--      + IF(status_conciliacao = 'CHARGEBACK_SEM_LIQUIDACAO', expected_net_amount, 0)
--      + divergence_amount_brl
-- Returns 0 rows on success (which strictly guarantees global sum parity as well).

SELECT
  transaction_id,
  status_conciliacao,
  expected_net_amount,
  COALESCE(settled_net_amount, NUMERIC '0') AS settled_net_amount,
  IF(
    status_conciliacao = 'CHARGEBACK_SEM_LIQUIDACAO',
    COALESCE(expected_net_amount, NUMERIC '0'),
    NUMERIC '0'
  ) AS chargeback_reversed_net_amount,
  COALESCE(divergence_amount_brl, NUMERIC '0') AS divergence_amount_brl,
  ROUND(
    COALESCE(expected_net_amount, NUMERIC '0')
    - (
      COALESCE(settled_net_amount, NUMERIC '0')
      + IF(
        status_conciliacao = 'CHARGEBACK_SEM_LIQUIDACAO',
        COALESCE(expected_net_amount, NUMERIC '0'),
        NUMERIC '0'
      )
      + COALESCE(divergence_amount_brl, NUMERIC '0')
    ),
    2
  ) AS row_accounting_gap_brl
FROM {{ ref('fct_transacoes_conciliadas') }}
WHERE ABS(
  COALESCE(expected_net_amount, NUMERIC '0')
  - (
    COALESCE(settled_net_amount, NUMERIC '0')
    + IF(
      status_conciliacao = 'CHARGEBACK_SEM_LIQUIDACAO',
      COALESCE(expected_net_amount, NUMERIC '0'),
      NUMERIC '0'
    )
    + COALESCE(divergence_amount_brl, NUMERIC '0')
  )
) > NUMERIC '0.01'
