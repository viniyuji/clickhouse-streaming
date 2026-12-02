-- depends_on: {{ ref('silver_venda_itens') }}
{{
    config(
        materialized='materialized_view',
        engine='ReplacingMergeTree(cdc_version, is_deleted)',
        order_by='(item_id)',
        catchup=true,
        post_hook="""
            CREATE MATERIALIZED VIEW IF NOT EXISTS gold.gold_vendas_detalhadas_on_venda_mv
            TO gold.gold_vendas_detalhadas
            AS
            SELECT
                i.id AS item_id,
                v.id AS venda_id,
                v.data_venda AS data_venda,
                v.data_venda_dia AS data_venda_dia,
                v.cliente_id AS cliente_id,
                c.nome AS cliente_nome,
                c.documento AS cliente_documento,
                i.produto_id AS produto_id,
                p.nome AS produto_nome,
                p.cod_barras AS produto_cod_barras,
                i.valor AS valor,
                i.desconto AS desconto,
                i.valor_liquido_unitario AS valor_liquido_unitario,
                i.quantidade AS quantidade,
                i.valor_total_bruto AS valor_total_bruto,
                i.valor_total_liquido AS valor_total_liquido,
                i.status AS status,
                toInt64(0) AS before_produto_id,
                CAST(toDecimal64(0, 2) AS Decimal(18, 2)) AS before_valor,
                CAST(toDecimal64(0, 2) AS Decimal(18, 2)) AS before_desconto,
                toInt32(0) AS before_quantidade,
                toLowCardinality('') AS before_status,
                toLowCardinality('c') AS cdc_op,
                i.cdc_version AS cdc_version,
                toUInt8(0) AS is_deleted,
                now64(3, 'UTC') AS updated_at
            FROM silver.silver_vendas AS v
            INNER JOIN (
                SELECT * FROM silver.silver_venda_itens FINAL WHERE is_deleted = 0
            ) AS i
                ON i.venda_id = v.id
            LEFT JOIN (
                SELECT id, nome, documento FROM silver.silver_clientes FINAL WHERE is_deleted = 0
            ) AS c
                ON v.cliente_id = c.id
            LEFT JOIN (
                SELECT id, nome, cod_barras FROM silver.silver_produtos FINAL WHERE is_deleted = 0
            ) AS p
                ON i.produto_id = p.id
            LEFT ANTI JOIN (
                SELECT item_id FROM gold.gold_vendas_detalhadas
            ) AS existing
                ON existing.item_id = i.id
            WHERE v.cdc_op IN ('c', 'r')
              AND v.is_deleted = 0
        """,
    )
}}

-- Event-driven denormalized join of all 4 domain tables (venda_itens + vendas + clientes + produtos).
-- Triggered on `bronze_venda_itens` (with a companion `on_venda_mv` catch-up trigger in post_hook
-- to handle cross-topic arrival races when `venda_itens` flushes milliseconds before `vendas`).
SELECT
    i.id AS item_id,
    v.id AS venda_id,
    v.data_venda AS data_venda,
    v.data_venda_dia AS data_venda_dia,
    v.cliente_id AS cliente_id,
    c.nome AS cliente_nome,
    c.documento AS cliente_documento,
    i.produto_id AS produto_id,
    p.nome AS produto_nome,
    p.cod_barras AS produto_cod_barras,
    i.valor AS valor,
    i.desconto AS desconto,
    CAST(i.valor - i.desconto AS Decimal(18, 2)) AS valor_liquido_unitario,
    i.quantidade AS quantidade,
    CAST(i.valor * i.quantidade AS Decimal(18, 2)) AS valor_total_bruto,
    CAST((i.valor - i.desconto) * i.quantidade AS Decimal(18, 2)) AS valor_total_liquido,
    i.status AS status,
    i.before_produto_id AS before_produto_id,
    i.before_valor AS before_valor,
    i.before_desconto AS before_desconto,
    i.before_quantidade AS before_quantidade,
    i.before_status AS before_status,
    i.cdc_op AS cdc_op,
    i.cdc_version AS cdc_version,
    i.is_deleted AS is_deleted,
    i.ingested_at AS updated_at
FROM {{ ref('bronze_venda_itens') }} AS i
INNER JOIN {{ ref('silver_vendas') }} AS v FINAL
    ON i.venda_id = v.id
LEFT JOIN {{ ref('silver_clientes') }} AS c FINAL
    ON v.cliente_id = c.id
LEFT JOIN {{ ref('silver_produtos') }} AS p FINAL
    ON i.produto_id = p.id
