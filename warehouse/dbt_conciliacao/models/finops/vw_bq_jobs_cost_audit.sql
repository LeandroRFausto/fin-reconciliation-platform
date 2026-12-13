{{
  config(materialized='view')
}}

-- FinOps Job Audit View over us-central1 regional INFORMATION_SCHEMA
-- On-demand list reference: $6.25 per TiB billed (first 1 TiB/month Always Free)
SELECT
  job_id,
  creation_time,
  DATE(creation_time) AS job_date,
  user_email,
  job_type,
  statement_type,
  state,
  cache_hit,
  total_bytes_processed,
  ROUND(total_bytes_processed / POW(1024, 3), 4) AS gb_processed,
  total_bytes_billed,
  ROUND(total_bytes_billed / POW(1024, 3), 4) AS gb_billed,
  total_slot_ms,
  ROUND(total_slot_ms / 1000.0, 2) AS slot_seconds,
  ROUND((total_bytes_billed / POW(1024, 4)) * 6.25, 6) AS est_ondemand_usd,
  (SELECT value FROM UNNEST(labels) WHERE key = 'layer' LIMIT 1) AS layer_label,
  (SELECT value FROM UNNEST(labels) WHERE key = 'datacloud' LIMIT 1) AS datacloud_label,
  LEFT(REGEXP_REPLACE(query, r'\s+', ' '), 160) AS query_preview
FROM `fin-recon-leandro-dev`.`region-us-central1`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
  AND job_type = 'QUERY'
