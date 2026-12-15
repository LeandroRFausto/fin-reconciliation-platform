-- Volumetric parity gate ensuring Bronze Gateway count equals Silver Valid + Quarentena.
-- Returns 0 rows on success.
WITH counts AS (
  SELECT
    (SELECT COUNT(*) FROM {{ source('bronze', 'gateway_events') }}) AS bronze_cnt,
    (SELECT COUNT(*) FROM {{ ref('silver_gateway_events') }}) AS silver_cnt,
    (SELECT COUNT(*) FROM {{ ref('quarentena_transacoes_invalidas') }}) AS quarentena_cnt
)

SELECT
  bronze_cnt,
  silver_cnt,
  quarentena_cnt,
  bronze_cnt - (silver_cnt + quarentena_cnt) AS row_delta
FROM counts
WHERE bronze_cnt != (silver_cnt + quarentena_cnt)
