# ClickHouse Streaming Platform

End-to-end CDC streaming data platform built with PostgreSQL, Debezium, Redpanda, ClickHouse, and dbt:

```text
Faker (Python / uv)
   │ INSERT / UPDATE / DELETE
   ▼
PostgreSQL 16 (wal_level=logical, REPLICA IDENTITY FULL, dbz_publication)
   │ pgoutput
   ▼
Kafka Connect + Debezium 2.7 (ExtractNewRecordState SMT -> JSONEachRow)
   │ SASL SCRAM-SHA-256 + ACLs
   ▼
Redpanda (4 cdc.public.* topics) ──► Redpanda Console (http://localhost:8080)
   │ SASL SCRAM-SHA-256 via dbt-managed Named Collection
   ▼
ClickHouse 24.8 (streaming topology managed by dbt)
   ├── kafka.*   : 4 ENGINE = Kafka tables declared as dbt sources (_kafka__sources.yml, DDL via on-run-start)
   ├── bronze.*  : 4 MVs + append-only MergeTree (CDC event log + Kafka metadata + TTL) + bronze_dlq (multi-MV)
   ├── silver.*  : 4 MVs + ReplacingMergeTree(cdc_version, is_deleted)
   └── gold.*    : AggregatingMergeTree / SummingMergeTree MVs (including multi-MV CDC) + deduplicated analytical views
```

## Source Data Model (PostgreSQL)

- `clientes` (`id`, `nome`, `documento`)
- `produtos` (`id`, `nome`, `cod_barras`)
- `vendas` (`id`, `cliente_id`, `data_venda`)
- `venda_itens` (`id`, `venda_id`, `produto_id`, `valor`, `desconto`, `quantidade`, `status`)

## ClickHouse Configuration Managed in dbt

Nearly all ClickHouse configuration lives inside `dbt/`:

- **SASL Named Collection (`redpanda_kafka`)**: created and updated via the `on-run-start` hook (`dbt/macros/clickhouse_setup.sql`) using `dbt/dbt_project.yml` vars and `env_var()`.
- **Databases (`kafka`, `bronze`, `silver`, `gold`)**: provisioned by dbt.
- **`ENGINE = Kafka` tables as dbt `sources`**: declared in a single `dbt/models/_kafka__sources.yml` file (columns, topics, and consumer groups) with DDL automatically synced via `on-run-start` (`sync_kafka_source_tables`).
- **Materialized View chain & DLQ**: `kafka.* -> bronze.* -> silver.* -> gold.*`, plus `bronze_dlq` and `gold_cdc_eventos_minuto_agg` implemented as multi-MV models.
- **Shared CDC macro (`dbt/macros/cdc_helpers.sql`)**: centralizes Bronze CDC/Kafka metadata columns and monotonic `cdc_version` calculation.
- On the ClickHouse server itself (`infra/clickhouse/users.d/access.xml`), only `named_collection_control` is granted to the admin user.

## Quickstart

Prerequisites: Docker / Docker Compose, `uv`, and `make`.

```bash
# 1. Full setup from scratch: uv sync + Docker infra + dbt run + initial Faker seed + status
make bootstrap

# 2. Start continuous CDC streaming (INSERT, status/name UPDATE, and DELETE)
make stream

# 3. In another terminal, check Postgres vs ClickHouse parity and Gold top products
make status

# 4. Run dbt data quality tests (including empty DLQ assertion)
make dbt-test
```

## Main Commands (`make help`)

| Command | Description |
| --- | --- |
| `make bootstrap` | Full setup from scratch: `setup` + `up` + `dbt-run` + `seed` + `status` |
| `make up` / `make down` / `make clean` | Manage containers (and volumes with `clean`) |
| `make logs` | Follow container logs (`make logs SERVICE=clickhouse`) |
| `make dbt-run` | Sync Kafka sources and Bronze/Silver/Gold models in ClickHouse (supports `ARGS="--full-refresh --vars '{\"recreate_kafka_tables\": true}'"`) |
| `make dbt-test` | Run all 17 dbt data tests (including `assert_dlq_empty`) |
| `make dbt-docs` | Generate and serve dbt documentation and lineage DAG at `http://localhost:8088` |
| `make seed` | Run initial Faker batch load (optional: `make seed ARGS="--vendas 100"`) |
| `make stream` | Run continuous Faker CDC events (optional: `make stream ARGS="--rate 5 --max-events 20"`) |
| `make status` | Check Debezium status, Postgres/Bronze/Silver parity, DLQ, and Gold top products |
| `make psql` / `make clickhouse` | Open interactive SQL shells |

## Local Endpoints

- **Redpanda Console**: `http://localhost:8080`
- **Debezium Connect REST API**: `http://localhost:8083`
- **ClickHouse HTTP / Native**: `localhost:8123` / `localhost:9000`
- **PostgreSQL**: `localhost:5432`
- **Redpanda External Broker (SASL SCRAM-SHA-256)**: `localhost:19092`
