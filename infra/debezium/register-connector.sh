#!/bin/sh
set -eu

CONNECT_URL="${CONNECT_URL:-http://debezium:8083}"
CONNECTOR_NAME="postgres-vendas-connector"

echo "[debezium-init] Waiting for Kafka Connect API at ${CONNECT_URL}..."
until curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; do
  sleep 2
done

# Emits the native Debezium CDC envelope (before, after, op, source, ts_ms)
# so ClickHouse Materialized Views can compute event-driven +after / -before retractions.
PAYLOAD=$(cat <<EOF
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "tasks.max": "1",
  "database.hostname": "postgres",
  "database.port": "5432",
  "database.user": "${POSTGRES_DEBEZIUM_USER}",
  "database.password": "${POSTGRES_DEBEZIUM_PASSWORD}",
  "database.dbname": "${POSTGRES_DB}",
  "topic.prefix": "${DEBEZIUM_TOPIC_PREFIX}",
  "plugin.name": "pgoutput",
  "slot.name": "debezium_vendas_slot",
  "publication.name": "dbz_publication",
  "publication.autocreate.mode": "disabled",
  "table.include.list": "public.clientes,public.produtos,public.vendas,public.venda_itens",
  "snapshot.mode": "initial",
  "decimal.handling.mode": "string",
  "tombstones.on.delete": "false",
  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false"
}
EOF
)

echo "[debezium-init] Registering/updating connector '${CONNECTOR_NAME}'..."
HTTP_CODE=$(curl -sS -o /tmp/connector_resp.json -w "%{http_code}" \
  -X PUT \
  -H "Accept: application/json" \
  -H "Content-Type: application/json" \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config" \
  -d "${PAYLOAD}")

cat /tmp/connector_resp.json
echo ""

if [ "$HTTP_CODE" -lt 200 ] || [ "$HTTP_CODE" -ge 300 ]; then
  echo "[debezium-init] ERROR registering connector (HTTP ${HTTP_CODE})."
  exit 1
fi

echo "[debezium-init] Checking connector status..."
sleep 2
curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status"
echo ""
echo "[debezium-init] Connector '${CONNECTOR_NAME}' configured successfully!"
