-- Ensure no malformed Kafka messages landed in the Dead Letter Queue.
SELECT *
FROM {{ ref('bronze_dlq') }}
