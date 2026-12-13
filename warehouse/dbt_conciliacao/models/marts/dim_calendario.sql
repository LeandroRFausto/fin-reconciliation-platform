{{
  config(materialized='table')
}}

WITH calendar_dates AS (
  SELECT day_date
  FROM UNNEST(GENERATE_DATE_ARRAY(DATE '2026-11-01', DATE '2026-12-31', INTERVAL 1 DAY)) AS day_date
)

SELECT
  day_date AS calendar_date,
  EXTRACT(YEAR FROM day_date) AS year_num,
  EXTRACT(MONTH FROM day_date) AS month_num,
  EXTRACT(DAY FROM day_date) AS day_num,
  FORMAT_DATE('%Y-%m', day_date) AS competencia_mes,
  EXTRACT(DAYOFWEEK FROM day_date) IN (1, 7) AS is_weekend,
  EXTRACT(DAY FROM day_date) = 1 AS is_month_start,
  day_date = LAST_DAY(day_date, MONTH) AS is_month_end
FROM calendar_dates
