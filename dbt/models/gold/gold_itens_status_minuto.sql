{{
    config(
        materialized='view',
    )
}}

WITH itens_agg AS (
    SELECT
        minuto,
        status,
        produto_id,
        sum(qtd_eventos) AS qtd_eventos,
        sum(qtd_criacoes) AS qtd_criacoes,
        sum(qtd_atualizacoes) AS qtd_atualizacoes,
        sum(qtd_exclusoes) AS qtd_exclusoes,
        sum(soma_quantidade_eventos) AS soma_quantidade_eventos,
        sum(soma_valor_liquido_eventos) AS soma_valor_liquido_eventos
    FROM {{ ref('gold_itens_status_minuto_agg') }}
    GROUP BY minuto, status, produto_id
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
    i.minuto,
    i.status,
    i.produto_id,
    if(length(p.nome) > 0, p.nome, 'Desconhecido') AS produto_nome,
    p.cod_barras,
    i.qtd_eventos,
    i.qtd_criacoes,
    i.qtd_atualizacoes,
    i.qtd_exclusoes,
    i.soma_quantidade_eventos,
    i.soma_valor_liquido_eventos
FROM itens_agg AS i
LEFT JOIN produtos_ativos AS p
    ON i.produto_id = p.id
