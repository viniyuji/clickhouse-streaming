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

help: ## List available commands
	@grep -hE '^[a-zA-Z0-9_-]+:.*##' Makefile | awk -F ':.*## ' '{printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

setup: ## Create .env (if missing) and sync Python dependencies with uv
	@[ -f .env ] || cp .env.example .env
	uv sync

up: ## Start all Docker infrastructure services
	@[ -f .env ] || cp .env.example .env
	docker compose up -d --wait

down: ## Stop and remove containers (preserve volumes)
	docker compose down

clean: ## Stop containers and remove volumes (full reset)
	docker compose down -v --remove-orphans

logs: ## Follow container logs (optional: SERVICE=clickhouse)
	docker compose logs -f $(SERVICE)

bootstrap: setup up dbt-run ## Full setup from scratch (setup + up + dbt-run + seed + status)
	@sleep 2
	@$(MAKE) seed
	@sleep 3
	@$(MAKE) status

dbt-run: ## Sync ClickHouse via dbt (optional: ARGS="--full-refresh --vars '{\"recreate_kafka_tables\": true}'")
	$(DBT) run $(ARGS)

dbt-test: ## Run dbt data quality tests
	$(DBT) test

dbt-docs: ## Generate and serve dbt docs and lineage DAG (port 8088)
	$(DBT) docs generate
	$(DBT) docs serve --port 8088

seed: ## Initial Faker batch load into Postgres (optional: ARGS="--vendas 100")
	uv run python scripts/generate_data.py --mode seed $(ARGS)

stream: ## Stream continuous Faker CDC events (optional: ARGS="--rate 5 --max-events 20")
	uv run python scripts/generate_data.py --mode stream $(ARGS)

status: ## Check Debezium status, Postgres/ClickHouse parity, DLQ, and Gold
	uv run python scripts/check_pipeline.py

psql: ## Open interactive psql shell on Postgres
	docker compose exec postgres psql -U $${POSTGRES_USER:-postgres} -d $${POSTGRES_DB:-vendas_db}

clickhouse: ## Open authenticated clickhouse-client shell
	docker compose exec clickhouse clickhouse-client --user $${CLICKHOUSE_USER:-admin} --password $${CLICKHOUSE_PASSWORD:-clickhouse_secret}
