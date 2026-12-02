# ClickHouse Streaming Platform

Event-driven CDC streaming pipeline using PostgreSQL, Debezium, Redpanda, ClickHouse, and dbt.

## Architecture

![Architecture](assets/architecture.png)

- **PostgreSQL 16**: Source database with logical replication (`clientes`, `produtos`, `vendas`, `venda_itens`).
- **Debezium 2.7 (Kafka Connect)**: Streams native `{before, after, op}` CDC envelopes.
- **Redpanda + Console**: Kafka-compatible broker secured with SASL SCRAM-SHA-256 and ACLs.
- **ClickHouse 24.8 + dbt**: 100% Materialized View topology managed by dbt (`kafka` sources -> `bronze` -> `silver` -> `gold` with `+after` / `-before` retractions).
- **Python + Faker (`uv`)**: Generates initial seed data and continuous `INSERT` / `UPDATE` / `DELETE` events.

## Quickstart

Prerequisites: Docker / Docker Compose, `uv`, and `make`.

```bash
# Start infra, run dbt models, load initial data, and check parity
make bootstrap

# Stream continuous CDC events (INSERT, UPDATE, DELETE)
make stream

# Check Postgres vs ClickHouse row & revenue parity
make status

# Run dbt data tests
make dbt-test

# Stop containers (or `make clean` to also remove volumes)
make down
```

Run `make help` to see all available commands.

## Local Endpoints

- **Redpanda Console**: `http://localhost:8080`
- **Debezium Connect API**: `http://localhost:8083`
- **ClickHouse HTTP / Native**: `localhost:8123` / `localhost:9000`
- **PostgreSQL**: `localhost:5432`
