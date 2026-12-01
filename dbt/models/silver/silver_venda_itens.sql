{{
    config(
        materialized='materialized_view',
        engine='ReplacingMergeTree(cdc_version, is_deleted)',
        order_by='(id)',
        catchup=true,
    )
}}

SELECT
    id,
    venda_id,
    produto_id,
    valor,
    desconto,
    CAST(valor - desconto AS Decimal(18, 2)) AS valor_liquido_unitario,
    quantidade,
    CAST(valor * quantidade AS Decimal(18, 2)) AS valor_total_bruto,
    CAST((valor - desconto) * quantidade AS Decimal(18, 2)) AS valor_total_liquido,
    status,
    cdc_op,
    cdc_version,
    is_deleted,
    ingested_at AS updated_at
FROM {{ ref('bronze_venda_itens') }}
