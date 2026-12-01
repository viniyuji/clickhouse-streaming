{{
    config(
        materialized='materialized_view',
        engine='ReplacingMergeTree(cdc_version, is_deleted)',
        order_by='(id)',
        catchup=true,
    )
}}

SELECT
    id,
    trimBoth(nome) AS nome,
    trimBoth(cod_barras) AS cod_barras,
    cdc_op,
    cdc_version,
    is_deleted,
    ingested_at AS updated_at
FROM {{ ref('bronze_produtos') }}
