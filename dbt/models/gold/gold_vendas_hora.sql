{{
    config(
        materialized='view',
    )
}}

SELECT
    hora,
    uniqMerge(qtd_vendas_state) AS qtd_vendas,
    uniqMerge(qtd_clientes_unicos_state) AS qtd_clientes_unicos,
    minMerge(primeira_venda_state) AS primeira_venda,
    maxMerge(ultima_venda_state) AS ultima_venda
FROM {{ ref('gold_vendas_hora_agg') }}
GROUP BY hora
