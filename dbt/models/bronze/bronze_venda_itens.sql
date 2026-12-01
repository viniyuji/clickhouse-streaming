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
    venda_id,
    produto_id,
    toDecimal64OrZero(valor, 2) AS valor,
    toDecimal64OrZero(desconto, 2) AS desconto,
    quantidade,
    status,
    {{ cdc_bronze_metadata() }}
FROM {{ source('kafka', 'kafka_venda_itens') }}
WHERE length(_error) = 0
