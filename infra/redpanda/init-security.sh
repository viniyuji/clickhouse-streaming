#!/usr/bin/env bash
set -euo pipefail

ADMIN_API="redpanda:9644"
BROKER="redpanda:9092"

echo "[redpanda-init] Aguardando Redpanda Admin API ficar disponivel..."
until rpk cluster health --api-urls "$ADMIN_API" >/dev/null 2>&1; do
  sleep 2
done

create_or_update_user() {
  local username="$1"
  local password="$2"
  if rpk security user list --api-urls "$ADMIN_API" 2>/dev/null | grep -qw "$username"; then
    echo "[redpanda-init] Usuario '$username' ja existe."
  else
    echo "[redpanda-init] Criando usuario SASL SCRAM-SHA-256 '$username'..."
    rpk security user create "$username" \
      --password "$password" \
      --mechanism scram-sha-256 \
      --api-urls "$ADMIN_API"
  fi
}

# 1. Usuarios SASL SCRAM-SHA-256
create_or_update_user "$REDPANDA_ADMIN_USER" "$REDPANDA_ADMIN_PASSWORD"
create_or_update_user "$REDPANDA_DEBEZIUM_USER" "$REDPANDA_DEBEZIUM_PASSWORD"
create_or_update_user "$REDPANDA_CLICKHOUSE_USER" "$REDPANDA_CLICKHOUSE_PASSWORD"

RPK_AUTH=(
  --brokers "$BROKER"
  --user "$REDPANDA_ADMIN_USER"
  --password "$REDPANDA_ADMIN_PASSWORD"
  --sasl-mechanism SCRAM-SHA-256
)

# 2. ACLs de menor privilegio para o usuario Debezium (Kafka Connect)
echo "[redpanda-init] Aplicando ACLs para usuario '$REDPANDA_DEBEZIUM_USER'..."
rpk security acl create "${RPK_AUTH[@]}" \
  --allow-principal "User:${REDPANDA_DEBEZIUM_USER}" \
  --operation all \
  --topic "${DEBEZIUM_TOPIC_PREFIX}." \
  --resource-pattern-type prefixed

rpk security acl create "${RPK_AUTH[@]}" \
  --allow-principal "User:${REDPANDA_DEBEZIUM_USER}" \
  --operation all \
  --topic "connect_" \
  --resource-pattern-type prefixed

rpk security acl create "${RPK_AUTH[@]}" \
  --allow-principal "User:${REDPANDA_DEBEZIUM_USER}" \
  --operation read,describe \
  --group "connect-" \
  --resource-pattern-type prefixed

rpk security acl create "${RPK_AUTH[@]}" \
  --allow-principal "User:${REDPANDA_DEBEZIUM_USER}" \
  --operation describe,create,idempotent_write \
  --cluster

# 3. ACLs de menor privilegio para o usuario ClickHouse (consumidor somente leitura nos topicos CDC)
echo "[redpanda-init] Aplicando ACLs para usuario '$REDPANDA_CLICKHOUSE_USER'..."
rpk security acl create "${RPK_AUTH[@]}" \
  --allow-principal "User:${REDPANDA_CLICKHOUSE_USER}" \
  --operation read,describe \
  --topic "${DEBEZIUM_TOPIC_PREFIX}." \
  --resource-pattern-type prefixed

rpk security acl create "${RPK_AUTH[@]}" \
  --allow-principal "User:${REDPANDA_CLICKHOUSE_USER}" \
  --operation read,describe \
  --group "clickhouse_" \
  --resource-pattern-type prefixed

# 4. Pre-criacao dos topicos CDC (garante que ClickHouse/dbt podem conectar imediatamente)
TOPICS=(
  "${DEBEZIUM_TOPIC_PREFIX}.public.clientes"
  "${DEBEZIUM_TOPIC_PREFIX}.public.produtos"
  "${DEBEZIUM_TOPIC_PREFIX}.public.vendas"
  "${DEBEZIUM_TOPIC_PREFIX}.public.venda_itens"
)

for topic in "${TOPICS[@]}"; do
  if rpk topic list "${RPK_AUTH[@]}" | awk 'NR>1 {print $1}' | grep -qx "$topic"; then
    echo "[redpanda-init] Topico '$topic' ja existe."
  else
    echo "[redpanda-init] Criando topico '$topic'..."
    rpk topic create "$topic" "${RPK_AUTH[@]}" --partitions 1 --replicas 1
  fi
done

echo "[redpanda-init] Seguranca (SASL + ACLs) e topicos CDC configurados com sucesso!"
