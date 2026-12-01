SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

ifneq (,$(wildcard .env))
include .env
export
endif

export DBT_PROJECT_DIR := dbt
export DBT_PROFILES_DIR := dbt
DBT := uv run dbt

.PHONY: help setup up down clean logs bootstrap dbt-run dbt-test dbt-docs seed stream status psql clickhouse

help: ## Lista os comandos disponiveis
	@grep -hE '^[a-zA-Z0-9_-]+:.*##' Makefile | awk -F ':.*## ' '{printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

setup: ## Cria .env (se nao existir) e instala dependencias com uv
	@[ -f .env ] || cp .env.example .env
	uv sync

up: ## Sobe toda a infraestrutura Docker
	@[ -f .env ] || cp .env.example .env
	docker compose up -d --wait

down: ## Para e remove os conteineres (preserva volumes)
	docker compose down

clean: ## Para os conteineres e apaga volumes (reset total)
	docker compose down -v --remove-orphans

logs: ## Mostra logs (opcional: SERVICE=clickhouse)
	docker compose logs -f $(SERVICE)

bootstrap: setup up dbt-run seed ## Sobe tudo do zero (setup + up + dbt-run + seed + status)
	@sleep 3
	@$(MAKE) status

dbt-run: ## Cria/atualiza ClickHouse via dbt (opcional: ARGS="--full-refresh --vars '{\"recreate_kafka_tables\": true}'")
	$(DBT) run $(ARGS)

dbt-test: ## Executa os testes de qualidade do dbt
	$(DBT) test

dbt-docs: ## Gera e abre a documentacao/DAG do dbt (porta 8088)
	$(DBT) docs generate
	$(DBT) docs serve --port 8088

seed: ## Carga inicial com Faker no Postgres (opcional: ARGS="--vendas 100")
	uv run python scripts/generate_data.py --mode seed $(ARGS)

stream: ## Gera eventos CDC continuos com Faker (opcional: ARGS="--rate 5 --max-events 20")
	uv run python scripts/generate_data.py --mode stream $(ARGS)

status: ## Verifica Debezium, paridade Postgres/ClickHouse, DLQ e Gold
	uv run python scripts/check_pipeline.py

psql: ## Abre shell psql no Postgres
	docker compose exec postgres psql -U $${POSTGRES_USER:-postgres} -d $${POSTGRES_DB:-vendas_db}

clickhouse: ## Abre clickhouse-client autenticado
	docker compose exec clickhouse clickhouse-client --user $${CLICKHOUSE_USER:-admin} --password $${CLICKHOUSE_PASSWORD:-clickhouse_secret}
