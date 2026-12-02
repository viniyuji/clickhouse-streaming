-- Ensure +after / -before retractions in gold_faturamento_produto_dia never drift negative.
SELECT
    data_venda_dia,
    produto_id,
    sum(qtd_itens_ativos) AS qtd_itens_ativos,
    sum(qtd_unidades) AS qtd_unidades,
    sum(receita_liquida) AS receita_liquida
FROM {{ ref('gold_faturamento_produto_dia') }}
GROUP BY data_venda_dia, produto_id
HAVING qtd_itens_ativos < 0
    OR qtd_unidades < 0
    OR receita_liquida < 0
