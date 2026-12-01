# ClickHouse Streaming Platform

Plataforma de dados com suporte a streaming CDC de ponta a ponta:

```text
Faker (Python/uv)
   │ INSERT / UPDATE / DELETE
   ▼
PostgreSQL 16 (wal_level=logical, REPLICA IDENTITY FULL, dbz_publication)
   │ pgoutput
   ▼
Kafka Connect + Debezium 2.7 (ExtractNewRecordState SMT -> JSONEachRow)
   │ SASL SCRAM-SHA-256 + ACLs
   ▼
Redpanda (4 tópicos cdc.public.*) ──► Redpanda Console (http://localhost:8080)
   │ SASL SCRAM-SHA-256 via Named Collection gerenciada pelo dbt
   ▼
ClickHouse 24.8 (100% da topologia gerenciada pelo dbt)
   ├── kafka.*   : 4 tabelas ENGINE = Kafka declaradas como dbt sources (_kafka__sources.yml, DDL via on-run-start)
   ├── bronze.*  : 4 MVs + MergeTree append-only (log CDC + metadados Kafka + TTL) + bronze_dlq (multi-MV)
   ├── silver.*  : 4 MVs + ReplacingMergeTree(cdc_version, is_deleted)
   └── gold.*    : MVs AggregatingMergeTree / SummingMergeTree (incluindo multi-MV CDC) + Views analíticas deduplicadas
```

## Modelo de Dados (PostgreSQL)

- `clientes` (`id`, `nome`, `documento`)
- `produtos` (`id`, `nome`, `cod_barras`)
- `vendas` (`id`, `cliente_id`, `data_venda`)
- `venda_itens` (`id`, `venda_id`, `produto_id`, `valor`, `desconto`, `quantidade`, `status`)

## Configurações do ClickHouse mantidas no dbt

Praticamente toda a configuração do ClickHouse vive em `dbt/`:

- **Named Collection com SASL (`redpanda_kafka`)**: criada/atualizada via hook `on-run-start` (`dbt/macros/clickhouse_setup.sql`) usando as `vars` do `dbt/dbt_project.yml` e `env_var()`.
- **Databases (`kafka`, `bronze`, `silver`, `gold`)**: criados via dbt.
- **Tabelas `ENGINE = Kafka` como `sources` dbt**: declaradas em um único `dbt/models/_kafka__sources.yml` (colunas, tópicos e consumer groups) com DDL criado automaticamente pelo hook `on-run-start` (`sync_kafka_source_tables`).
- **Cadeia de Materialized Views & DLQ**: `kafka.* -> bronze.* -> silver.* -> gold.*` e `bronze_dlq` / `gold_cdc_eventos_minuto_agg` como modelos multi-MV.
- **Macro CDC centralizada (`dbt/macros/cdc_helpers.sql`)**: evita repetição dos metadados CDC/Kafka e do cálculo de `cdc_version` na camada Bronze.
- No servidor ClickHouse (`infra/clickhouse/users.d/access.xml`), fica apenas a permissão `named_collection_control` para o usuário admin.

## Quickstart

Pré-requisitos: Docker / Docker Compose, `uv` e `make`.

```bash
# 1. Sobe tudo do zero: uv sync + infra Docker + dbt run + carga inicial Faker + status
make bootstrap

# 2. Inicia streaming contínuo (INSERT, UPDATE de status/nome e DELETE)
make stream

# 3. Em outro terminal, acompanha paridade Postgres vs ClickHouse + Top produtos Gold
make status

# 4. Executa testes de qualidade dbt (inclui validação de DLQ vazia)
make dbt-test
```

## Principais Comandos (`make help`)

| Comando | Descrição |
| --- | --- |
| `make bootstrap` | Sobe tudo do zero: `setup` + `up` + `dbt-run` + `seed` + `status` |
| `make up` / `make down` / `make clean` | Gerencia os contêineres (e volumes no `clean`) |
| `make logs` | Acompanha logs (`make logs SERVICE=clickhouse`) |
| `make dbt-run` | Aplica sources/tabelas Kafka e cadeia Bronze/Silver/Gold no ClickHouse (aceita `ARGS="--full-refresh --vars '{\"recreate_kafka_tables\": true}'"`) |
| `make dbt-test` | Roda todos os 17 testes dbt (incluindo `assert_dlq_empty`) |
| `make dbt-docs` | Gera e serve o grafo de linhagem (DAG) em `http://localhost:8088` |
| `make seed` | Carga inicial com Faker (opcional: `make seed ARGS="--vendas 100"`) |
| `make stream` | Eventos CDC contínuos (opcional: `make stream ARGS="--rate 5 --max-events 20"`) |
| `make status` | Mostra status do Debezium, paridade Postgres/Bronze/Silver, DLQ e Gold |
| `make psql` / `make clickhouse` | Abre shells SQL interativos |

## Serviços Locais

- **Redpanda Console**: `http://localhost:8080`
- **Debezium Connect REST API**: `http://localhost:8083`
- **ClickHouse HTTP / Native**: `localhost:8123` / `localhost:9000`
- **PostgreSQL**: `localhost:5432`
- **Redpanda External Broker (SASL SCRAM-SHA-256)**: `localhost:19092`
