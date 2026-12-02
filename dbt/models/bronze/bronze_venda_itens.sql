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

-- Parses both the effective row (after on c/r/u, before on d) AND the explicit `before` state
-- so downstream Gold Materialized Views can emit +after / -before deltas in real time.
SELECT
    JSONExtractInt({{ cdc_effective_row_json() }}, 'id') AS id,
    JSONExtractInt({{ cdc_effective_row_json() }}, 'venda_id') AS venda_id,
    JSONExtractInt({{ cdc_effective_row_json() }}, 'produto_id') AS produto_id,
    toDecimal64OrZero(JSONExtractString({{ cdc_effective_row_json() }}, 'valor'), 2) AS valor,
    toDecimal64OrZero(JSONExtractString({{ cdc_effective_row_json() }}, 'desconto'), 2) AS desconto,
    toInt32(JSONExtractInt({{ cdc_effective_row_json() }}, 'quantidade')) AS quantidade,
    toLowCardinality(JSONExtractString({{ cdc_effective_row_json() }}, 'status')) AS status,
    -- Previous state (`before`) populated on UPDATE ('u') and DELETE ('d')
    JSONExtractInt(JSONExtractRaw(raw, 'before'), 'produto_id') AS before_produto_id,
    toDecimal64OrZero(JSONExtractString(JSONExtractRaw(raw, 'before'), 'valor'), 2) AS before_valor,
    toDecimal64OrZero(JSONExtractString(JSONExtractRaw(raw, 'before'), 'desconto'), 2) AS before_desconto,
    toInt32(JSONExtractInt(JSONExtractRaw(raw, 'before'), 'quantidade')) AS before_quantidade,
    toLowCardinality(JSONExtractString(JSONExtractRaw(raw, 'before'), 'status')) AS before_status,
    {{ cdc_bronze_metadata() }}
FROM {{ source('kafka', 'kafka_venda_itens') }}
WHERE length(_error) = 0
  AND isValidJSON(raw)
