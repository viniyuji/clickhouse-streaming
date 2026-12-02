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

-- Multi-MV model: creates target table `bronze.bronze_dlq` and 4 Materialized Views
-- capturing Kafka read errors or invalid JSON payloads across all CDC topics.
{%- for entity in ['clientes', 'produtos', 'vendas', 'venda_itens'] %}
-- {{ entity }}:begin
SELECT
    toLowCardinality(_topic) AS kafka_topic,
    toInt32(_partition) AS kafka_partition,
    toInt64(_offset) AS kafka_offset,
    if(length(_error) > 0, _raw_message, raw) AS raw_message,
    if(length(_error) > 0, _error, 'Invalid JSON payload') AS error_message,
    now64(3, 'UTC') AS ingested_at
FROM {{ source('kafka', 'kafka_' ~ entity) }}
WHERE length(_error) > 0
   OR NOT isValidJSON(raw)
-- {{ entity }}:end
{%- if not loop.last %}
UNION ALL
{%- endif %}
{%- endfor %}
