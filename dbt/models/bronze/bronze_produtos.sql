{{
    config(
        materialized='materialized_view',
        engine='MergeTree()',
        order_by='(id, cdc_version)',
        partition_by='toYYYYMM(ingested_at)',
        ttl='toDateTime(ingested_at) + INTERVAL ' ~ var('bronze_ttl_days', 30) ~ ' DAY',
        catchup=false,
        query_settings={'stream_like_engine_allow_direct_select': 1},
    )
}}

SELECT
    id,
    nome,
    cod_barras,
    {{ cdc_bronze_metadata() }}
FROM {{ source('kafka', 'kafka_produtos') }}
WHERE length(_error) = 0
