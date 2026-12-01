{{
    config(
        materialized='materialized_view',
        engine='AggregatingMergeTree()',
        order_by='(cliente_id)',
        catchup=true,
    )
}}

SELECT
    cliente_id,
    uniqState(id) AS qtd_vendas_state,
    minState(data_venda) AS primeira_venda_state,
    maxState(data_venda) AS ultima_venda_state
FROM {{ ref('silver_vendas') }}
WHERE is_deleted = 0
GROUP BY cliente_id
