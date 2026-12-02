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
    JSONExtractInt({{ cdc_effective_row_json() }}, 'id') AS id,
    JSONExtractString({{ cdc_effective_row_json() }}, 'nome') AS nome,
    JSONExtractString({{ cdc_effective_row_json() }}, 'cod_barras') AS cod_barras,
    {{ cdc_bronze_metadata() }}
FROM {{ source('kafka', 'kafka_produtos') }}
WHERE length(_error) = 0
  AND isValidJSON(raw)
