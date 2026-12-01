{{
    config(
        materialized='materialized_view',
        engine='SummingMergeTree()',
        order_by='(minuto, status, produto_id)',
        catchup=true,
    )
}}

SELECT
    toStartOfMinute(toDateTime(updated_at, 'UTC')) AS minuto,
    status,
    produto_id,
    toUInt64(count()) AS qtd_eventos,
    toUInt64(countIf(cdc_op IN ('c', 'r'))) AS qtd_criacoes,
    toUInt64(countIf(cdc_op = 'u')) AS qtd_atualizacoes,
    toUInt64(countIf(is_deleted = 1)) AS qtd_exclusoes,
    toInt64(sum(quantidade)) AS soma_quantidade_eventos,
    CAST(sum(valor_total_liquido) AS Decimal(18, 2)) AS soma_valor_liquido_eventos
FROM {{ ref('silver_venda_itens') }}
GROUP BY minuto, status, produto_id
