{{
    config(
        materialized='view',
    )
}}

WITH itens_ativos AS (
    SELECT
        produto_id,
        status,
        quantidade,
        desconto,
        valor_total_bruto,
        valor_total_liquido
    FROM {{ ref('silver_venda_itens') }} FINAL
    WHERE is_deleted = 0
),
produtos_ativos AS (
    SELECT
        id,
        nome,
        cod_barras
    FROM {{ ref('silver_produtos') }} FINAL
    WHERE is_deleted = 0
)

SELECT
    i.produto_id,
    if(length(any(p.nome)) > 0, any(p.nome), 'Desconhecido') AS produto_nome,
    any(p.cod_barras) AS cod_barras,
    countIf(i.status IN ('CONFIRMADO', 'PENDENTE')) AS qtd_itens_ativos,
    countIf(i.status IN ('CANCELADO', 'DEVOLVIDO')) AS qtd_itens_cancelados_devolvidos,
    sumIf(i.quantidade, i.status IN ('CONFIRMADO', 'PENDENTE')) AS qtd_unidades,
    sumIf(i.valor_total_bruto, i.status IN ('CONFIRMADO', 'PENDENTE')) AS receita_bruta,
    sumIf(CAST(i.desconto * i.quantidade AS Decimal(18, 2)), i.status IN ('CONFIRMADO', 'PENDENTE')) AS total_descontos,
    sumIf(i.valor_total_liquido, i.status IN ('CONFIRMADO', 'PENDENTE')) AS receita_liquida
FROM itens_ativos AS i
LEFT JOIN produtos_ativos AS p
    ON i.produto_id = p.id
GROUP BY i.produto_id
