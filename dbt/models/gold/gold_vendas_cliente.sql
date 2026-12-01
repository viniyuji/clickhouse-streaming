{{
    config(
        materialized='view',
    )
}}

WITH vendas_agg AS (
    SELECT
        cliente_id,
        uniqMerge(qtd_vendas_state) AS qtd_vendas,
        minMerge(primeira_venda_state) AS primeira_venda,
        maxMerge(ultima_venda_state) AS ultima_venda
    FROM {{ ref('gold_vendas_cliente_agg') }}
    GROUP BY cliente_id
),
clientes_ativos AS (
    SELECT
        id,
        nome,
        documento
    FROM {{ ref('silver_clientes') }} FINAL
    WHERE is_deleted = 0
)

SELECT
    v.cliente_id,
    if(length(c.nome) > 0, c.nome, 'Desconhecido') AS cliente_nome,
    c.documento AS cliente_documento,
    v.qtd_vendas,
    v.primeira_venda,
    v.ultima_venda
FROM vendas_agg AS v
LEFT JOIN clientes_ativos AS c
    ON v.cliente_id = c.id
