{{
  config(materialized='view')
}}

SELECT
  job_date,
  COALESCE(layer_label, 'unlabeled') AS layer,
  COALESCE(datacloud_label, 'manual') AS attribution,
  COUNT(*) AS total_queries,
  COUNTIF(cache_hit) AS cached_queries,
  ROUND(SUM(gb_processed), 4) AS total_gb_processed,
  ROUND(SUM(gb_billed), 4) AS total_gb_billed,
  ROUND(SUM(slot_seconds), 2) AS total_slot_seconds,
  ROUND(SUM(est_ondemand_usd), 4) AS total_est_ondemand_usd
FROM {{ ref('vw_bq_jobs_cost_audit') }}
GROUP BY
  job_date,
  layer,
  attribution
ORDER BY
  job_date DESC,
  total_gb_processed DESC
