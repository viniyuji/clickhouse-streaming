{{
    config(
        materialized='view',
    )
}}

SELECT
    minuto,
    entidade,
    sum(qtd_snapshots) AS qtd_snapshots,
    sum(qtd_inserts) AS qtd_inserts,
    sum(qtd_updates) AS qtd_updates,
    sum(qtd_deletes) AS qtd_deletes,
    sum(qtd_total_eventos) AS qtd_total_eventos
FROM {{ ref('gold_cdc_eventos_minuto_agg') }}
GROUP BY minuto, entidade
