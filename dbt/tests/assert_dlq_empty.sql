-- Garante que nenhuma mensagem malformada foi descartada na Dead Letter Queue.
SELECT *
FROM {{ ref('bronze_dlq') }}
