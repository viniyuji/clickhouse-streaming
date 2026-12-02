{{
    config(
        materialized='materialized_view',
        engine='SummingMergeTree((qtd_itens_ativos, qtd_itens_cancelados_devolvidos, qtd_unidades, receita_bruta, total_descontos, receita_liquida))',
        order_by='(data_venda_dia, produto_id)',
        catchup=false,
        post_hook="{{ backfill_gold_faturamento_if_empty() }}",
    )
}}

-- Event-driven multi-MV aggregating `gold_vendas_detalhadas` by (data_venda_dia, produto_id)
-- using +after / -before retractions into SummingMergeTree.
-- Handles INSERT, UPDATE (status/discount changes), and DELETE in O(1) per event.

-- after:begin
SELECT
    data_venda_dia,
    produto_id,
    produto_nome,
    CAST(status IN ('CONFIRMADO', 'PENDENTE') AS Int64) AS qtd_itens_ativos,
    CAST(status IN ('CANCELADO', 'DEVOLVIDO') AS Int64) AS qtd_itens_cancelados_devolvidos,
    CAST(if(status IN ('CONFIRMADO', 'PENDENTE'), quantidade, 0) AS Int64) AS qtd_unidades,
    CAST(if(status IN ('CONFIRMADO', 'PENDENTE'), valor * quantidade, toDecimal64(0, 2)) AS Decimal(18, 2)) AS receita_bruta,
    CAST(if(status IN ('CONFIRMADO', 'PENDENTE'), desconto * quantidade, toDecimal64(0, 2)) AS Decimal(18, 2)) AS total_descontos,
    CAST(if(status IN ('CONFIRMADO', 'PENDENTE'), (valor - desconto) * quantidade, toDecimal64(0, 2)) AS Decimal(18, 2)) AS receita_liquida
FROM {{ ref('gold_vendas_detalhadas') }}
WHERE cdc_op IN ('c', 'r', 'u')
-- after:end
UNION ALL
-- before:begin
SELECT
    data_venda_dia,
    before_produto_id AS produto_id,
    produto_nome,
    -CAST(before_status IN ('CONFIRMADO', 'PENDENTE') AS Int64) AS qtd_itens_ativos,
    -CAST(before_status IN ('CANCELADO', 'DEVOLVIDO') AS Int64) AS qtd_itens_cancelados_devolvidos,
    -CAST(if(before_status IN ('CONFIRMADO', 'PENDENTE'), before_quantidade, 0) AS Int64) AS qtd_unidades,
    CAST(if(before_status IN ('CONFIRMADO', 'PENDENTE'), -(before_valor * before_quantidade), toDecimal64(0, 2)) AS Decimal(18, 2)) AS receita_bruta,
    CAST(if(before_status IN ('CONFIRMADO', 'PENDENTE'), -(before_desconto * before_quantidade), toDecimal64(0, 2)) AS Decimal(18, 2)) AS total_descontos,
    CAST(if(before_status IN ('CONFIRMADO', 'PENDENTE'), -((before_valor - before_desconto) * before_quantidade), toDecimal64(0, 2)) AS Decimal(18, 2)) AS receita_liquida
FROM {{ ref('gold_vendas_detalhadas') }}
WHERE cdc_op IN ('u', 'd')
-- before:end
