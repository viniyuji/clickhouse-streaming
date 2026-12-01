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
    cliente_id,
    data_venda,
    toDate(data_venda) AS data_venda_dia,
    toStartOfHour(data_venda) AS data_venda_hora,
    cdc_op,
    cdc_version,
    is_deleted,
    ingested_at AS updated_at
FROM {{ ref('bronze_vendas') }}
