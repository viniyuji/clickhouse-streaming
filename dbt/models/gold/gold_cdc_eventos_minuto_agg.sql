{{
    config(
        materialized='materialized_view',
        engine='SummingMergeTree()',
        order_by='(minuto, entidade)',
        catchup=true,
    )
}}

-- Multi-MV model: creates the target table `gold.gold_cdc_eventos_minuto_agg` and 4 MVs
-- (`..._clientes`, `..._produtos`, `..._vendas`, `..._venda_itens`) to monitor
-- CDC event throughput per minute and entity.
{%- for entity in ['clientes', 'produtos', 'vendas', 'venda_itens'] %}
-- {{ entity }}:begin
SELECT
    toStartOfMinute(toDateTime(ingested_at, 'UTC')) AS minuto,
    CAST('{{ entity }}' AS LowCardinality(String)) AS entidade,
    toUInt64(countIf(cdc_op = 'r')) AS qtd_snapshots,
    toUInt64(countIf(cdc_op = 'c')) AS qtd_inserts,
    toUInt64(countIf(cdc_op = 'u')) AS qtd_updates,
    toUInt64(countIf(cdc_op = 'd' OR is_deleted = 1)) AS qtd_deletes,
    toUInt64(count()) AS qtd_total_eventos
FROM {{ ref('bronze_' ~ entity) }}
GROUP BY minuto, entidade
-- {{ entity }}:end
{%- if not loop.last %}
UNION ALL
{%- endif %}
{%- endfor %}
