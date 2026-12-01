{{
    config(
        materialized='view',
    )
}}

WITH vendas_ativas AS (
    SELECT
        id,
        cliente_id,
        data_venda_dia
    FROM {{ ref('silver_vendas') }} FINAL
    WHERE is_deleted = 0
),
itens_ativos AS (
    SELECT
        id,
        venda_id,
        quantidade,
        desconto,
        valor_total_bruto,
        valor_total_liquido,
        status
    FROM {{ ref('silver_venda_itens') }} FINAL
    WHERE is_deleted = 0
)

SELECT
    v.data_venda_dia,
    i.status,
    uniqExact(v.id) AS qtd_vendas,
    uniqExact(v.cliente_id) AS qtd_clientes,
    count(i.id) AS qtd_itens,
    sum(i.quantidade) AS qtd_unidades,
    sum(i.valor_total_bruto) AS receita_bruta,
    sum(CAST(i.desconto * i.quantidade AS Decimal(18, 2))) AS total_descontos,
    sum(i.valor_total_liquido) AS receita_liquida,
    if(uniqExact(v.id) > 0, round(toFloat64(sum(i.valor_total_liquido)) / uniqExact(v.id), 2), 0.0) AS ticket_medio_venda
FROM itens_ativos AS i
INNER JOIN vendas_ativas AS v
    ON i.venda_id = v.id
GROUP BY
    v.data_venda_dia,
    i.status
