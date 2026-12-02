{% macro cdc_effective_row_json() -%}
    if(JSONExtractString(raw, 'op') = 'd', JSONExtractRaw(raw, 'before'), JSONExtractRaw(raw, 'after'))
{%- endmacro %}

{% macro cdc_bronze_metadata() -%}
    toLowCardinality(JSONExtractString(raw, 'op')) AS cdc_op,
    JSONExtractInt(JSONExtractRaw(raw, 'source'), 'ts_ms') AS cdc_source_ts_ms,
    JSONExtractInt(raw, 'ts_ms') AS cdc_ts_ms,
    CAST(JSONExtractString(raw, 'op') = 'd' AS UInt8) AS is_deleted,
    toUInt64(greatest(JSONExtractInt(raw, 'ts_ms'), 0)) * 1000000
        + (toUInt64(greatest(toInt64(_offset), 0)) % 1000000) AS cdc_version,
    toLowCardinality(_topic) AS kafka_topic,
    toInt32(_partition) AS kafka_partition,
    toInt64(_offset) AS kafka_offset,
    coalesce(_timestamp, toDateTime(0)) AS kafka_timestamp,
    now64(3, 'UTC') AS ingested_at
{%- endmacro %}

{% macro backfill_gold_faturamento_if_empty() %}
    {% if execute %}
        {% set cnt = run_query("SELECT count() FROM gold.gold_faturamento_produto_dia").columns[0].values()[0] | int %}
        {% if cnt == 0 %}
            {% do run_query("""
                INSERT INTO gold.gold_faturamento_produto_dia
                SELECT
                    data_venda_dia,
                    produto_id,
                    produto_nome,
                    CAST(status IN ('CONFIRMADO', 'PENDENTE') AS Int64) AS qtd_itens_ativos,
                    CAST(status IN ('CANCELADO', 'DEVOLVIDO') AS Int64) AS qtd_itens_cancelados_devolvidos,
                    CAST(if(status IN ('CONFIRMADO', 'PENDENTE'), quantidade, 0) AS Int64) AS qtd_unidades,
                    CAST(if(status IN ('CONFIRMADO', 'PENDENTE'), valor * quantidade, toDecimal64(0, 2)) AS Decimal(18, 2)) AS receita_bruta,
                    CAST(if(status IN ('CONFIRMADO', 'PENDENTE'), desconto * quantidade, toDecimal64(0, 2)) AS Decimal(18, 2)) AS total_descontos,
                    CAST(if(status IN ('CONFIRMADO', 'PENDENTE'), (valor - desconto) * quantidade, toDecimal64(0, 2)) AS Decimal(18, 2)) AS receita_liquida
                FROM gold.gold_vendas_detalhadas FINAL
                WHERE is_deleted = 0
            """) %}
            {{ log("Backfilled gold.gold_faturamento_produto_dia from gold.gold_vendas_detalhadas FINAL.", info=True) }}
        {% endif %}
    {% endif %}
{% endmacro %}
