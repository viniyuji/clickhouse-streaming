{{
    config(
        materialized='materialized_view',
        engine='SummingMergeTree()',
        order_by='(minuto, entidade)',
        catchup=true,
    )
}}

-- Modelo multi-MV: cria a tabela alvo `gold.gold_cdc_eventos_minuto_agg` e 4 MVs
-- (`..._clientes`, `..._produtos`, `..._vendas`, `..._venda_itens`) para monitorar
-- throughput de eventos CDC por minuto e entidade.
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
