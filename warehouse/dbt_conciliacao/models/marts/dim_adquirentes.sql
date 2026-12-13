{{
  config(materialized='table')
}}

SELECT DISTINCT
  TO_HEX(SHA256(acquirer_id)) AS acquirer_sk,
  acquirer_id,
  CASE acquirer_id
    WHEN 'ACQ_STONE' THEN 'Stone Pagamentos'
    WHEN 'ACQ_CIELO' THEN 'Cielo S.A.'
    WHEN 'ACQ_REDE' THEN 'Rede (Itau)'
    WHEN 'ACQ_PAGSEGURO' THEN 'PagBank / PagSeguro'
    WHEN 'ACQ_ADIQ' THEN 'Adiq Pagamentos'
    ELSE acquirer_id
  END AS acquirer_name
FROM {{ ref('dim_taxas_mdr_snapshot') }}
WHERE dbt_valid_to IS NULL
