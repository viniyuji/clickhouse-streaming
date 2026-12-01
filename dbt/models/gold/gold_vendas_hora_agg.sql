{{
    config(
        materialized='materialized_view',
        engine='AggregatingMergeTree()',
        order_by='(hora)',
        catchup=true,
    )
}}

SELECT
    data_venda_hora AS hora,
    uniqState(id) AS qtd_vendas_state,
    uniqState(cliente_id) AS qtd_clientes_unicos_state,
    minState(data_venda) AS primeira_venda_state,
    maxState(data_venda) AS ultima_venda_state
FROM {{ ref('silver_vendas') }}
WHERE is_deleted = 0
GROUP BY hora
