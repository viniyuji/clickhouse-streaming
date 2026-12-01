{{
    config(
        materialized='materialized_view',
        engine='MergeTree()',
        order_by='(ingested_at, kafka_topic, kafka_partition, kafka_offset)',
        partition_by='toYYYYMM(ingested_at)',
        ttl='toDateTime(ingested_at) + INTERVAL ' ~ var('bronze_ttl_days', 30) ~ ' DAY',
        catchup=false,
        query_settings={'stream_like_engine_allow_direct_select': 1},
    )
}}

-- Modelo multi-MV: cria a tabela alvo `bronze.bronze_dlq` e 4 Materialized Views
-- (`bronze_dlq_clientes`, `bronze_dlq_produtos`, `bronze_dlq_vendas`, `bronze_dlq_venda_itens`)
-- capturando erros de parsing quando `kafka_handle_error_mode = 'stream'`.
{%- for entity in ['clientes', 'produtos', 'vendas', 'venda_itens'] %}
-- {{ entity }}:begin
SELECT
    toLowCardinality(_topic) AS kafka_topic,
    toInt32(_partition) AS kafka_partition,
    toInt64(_offset) AS kafka_offset,
    _raw_message AS raw_message,
    _error AS error_message,
    now64(3, 'UTC') AS ingested_at
FROM {{ source('kafka', 'kafka_' ~ entity) }}
WHERE length(_error) > 0
-- {{ entity }}:end
{%- if not loop.last %}
UNION ALL
{%- endif %}
{%- endfor %}
