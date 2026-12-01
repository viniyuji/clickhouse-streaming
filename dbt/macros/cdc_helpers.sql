{% macro cdc_bronze_metadata() -%}
    __op AS cdc_op,
    __source_ts_ms AS cdc_source_ts_ms,
    __ts_ms AS cdc_ts_ms,
    CAST(__deleted = 'true' AS UInt8) AS is_deleted,
    toUInt64(greatest(__ts_ms, 0)) * 1000000 + (toUInt64(greatest(toInt64(_offset), 0)) % 1000000) AS cdc_version,
    toLowCardinality(_topic) AS kafka_topic,
    toInt32(_partition) AS kafka_partition,
    toInt64(_offset) AS kafka_offset,
    coalesce(_timestamp, toDateTime(0)) AS kafka_timestamp,
    now64(3, 'UTC') AS ingested_at
{%- endmacro %}
