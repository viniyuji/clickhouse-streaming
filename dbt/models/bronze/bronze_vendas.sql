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
    cliente_id,
    parseDateTime64BestEffortOrZero(data_venda, 6, 'UTC') AS data_venda,
    {{ cdc_bronze_metadata() }}
FROM {{ source('kafka', 'kafka_vendas') }}
WHERE length(_error) = 0
