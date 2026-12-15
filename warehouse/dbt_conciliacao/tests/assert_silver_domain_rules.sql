-- Domain row-condition checks across Silver operational tables:
-- positive amounts, non-future dates, and settlement_date >= transaction_date.
-- Returns 0 rows on success.
SELECT
  'silver_gateway_events' AS source_table,
  transaction_id AS record_id
FROM {{ ref('silver_gateway_events') }}
WHERE gross_amount < NUMERIC '0.01'
  OR transaction_date > CURRENT_DATE()

UNION ALL

SELECT
  'silver_bank_settlement' AS source_table,
  settlement_id AS record_id
FROM {{ ref('silver_bank_settlement') }}
WHERE settled_gross_amount < NUMERIC '0.01'
  OR transaction_date > CURRENT_DATE()
  OR settlement_date < transaction_date

UNION ALL

SELECT
  'silver_erp_orders' AS source_table,
  order_id AS record_id
FROM {{ ref('silver_erp_orders') }}
WHERE expected_gross_amount < NUMERIC '0.01'
  OR order_date > CURRENT_DATE()
