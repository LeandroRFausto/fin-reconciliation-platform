{{
  config(
    materialized='table',
    cluster_by=['acquirer_id', 'product_type']
  )
}}

SELECT
  rate_id,
  acquirer_id,
  product_type,
  mdr_rate,
  effective_from,
  effective_to,
  dbt_scd_id,
  dbt_valid_from,
  dbt_valid_to,
  effective_to = DATE '2099-12-31' AS is_current_rate
FROM {{ ref('dim_taxas_mdr_snapshot') }}
