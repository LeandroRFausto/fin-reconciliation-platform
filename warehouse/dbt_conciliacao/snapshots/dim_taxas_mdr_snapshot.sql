{% snapshot dim_taxas_mdr_snapshot %}

{{
  config(
    target_database='fin-recon-leandro-dev',
    target_schema='gold',
    unique_key='rate_id',
    strategy='check',
    check_cols=['mdr_rate', 'effective_from', 'effective_to']
  )
}}

SELECT
  TRIM(rate_id) AS rate_id,
  TRIM(UPPER(acquirer_id)) AS acquirer_id,
  TRIM(UPPER(product_type)) AS product_type,
  CAST(mdr_rate AS FLOAT64) AS mdr_rate,
  effective_from,
  effective_to,
  TIMESTAMP(updated_at) AS source_updated_at,
  ingestion_date
FROM {{ source('bronze', 'taxas_mdr') }}

{% endsnapshot %}
