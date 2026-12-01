#!/usr/bin/env python3
"""Inspeciona o estado de ponta a ponta da plataforma (PostgreSQL -> Debezium -> ClickHouse)."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request

import clickhouse_connect
import psycopg
from clickhouse_connect.driver.exceptions import ClickHouseError
from dotenv import load_dotenv
from rich.console import Console
from rich.table import Table

console = Console()


def get_pg_counts() -> dict[str, int]:
    conninfo = (
        f"host={os.getenv('POSTGRES_HOST', 'localhost')} "
        f"port={os.getenv('POSTGRES_PORT', '5432')} "
        f"dbname={os.getenv('POSTGRES_DB', 'vendas_db')} "
        f"user={os.getenv('POSTGRES_USER', 'postgres')} "
        f"password={os.getenv('POSTGRES_PASSWORD', 'postgres_secret')}"
    )
    counts: dict[str, int] = {}
    with psycopg.connect(conninfo) as conn, conn.cursor() as cur:
        for tbl in ("clientes", "produtos", "vendas", "venda_itens"):
            cur.execute(f"SELECT COUNT(*) FROM public.{tbl}")
            counts[tbl] = int(cur.fetchone()[0])
    return counts


def get_debezium_status() -> str:
    port = os.getenv("DEBEZIUM_CONNECT_PORT", "8083")
    url = f"http://localhost:{port}/connectors/postgres-vendas-connector/status"
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            conn_state = data.get("connector", {}).get("state", "UNKNOWN")
            tasks = data.get("tasks", [])
            task_state = tasks[0].get("state", "NO_TASK") if tasks else "NO_TASK"
            return f"connector={conn_state}, task0={task_state}"
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
        return f"ERRO ({exc})"


def get_ch_client() -> clickhouse_connect.driver.Client:
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "admin"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "clickhouse_secret"),
    )


def main() -> int:
    load_dotenv()

    console.print(f"[bold cyan]Debezium Status:[/bold cyan] {get_debezium_status()}\n")

    pg_counts = get_pg_counts()
    ch = get_ch_client()

    table = Table(title="Paridade de Dados: PostgreSQL vs ClickHouse (Bronze / Silver)")
    table.add_column("Entidade", style="cyan")
    table.add_column("PostgreSQL (atual)", justify="right", style="white")
    table.add_column("CH Bronze (eventos CDC)", justify="right", style="yellow")
    table.add_column("CH Silver FINAL (ativos)", justify="right", style="green")
    table.add_column("Paridade", justify="center")

    for entity in ("clientes", "produtos", "vendas", "venda_itens"):
        pg_n = pg_counts[entity]
        try:
            bronze_n = int(ch.command(f"SELECT count() FROM bronze.bronze_{entity}"))
        except ClickHouseError:
            bronze_n = -1
        try:
            silver_n = int(
                ch.command(
                    f"SELECT count() FROM silver.silver_{entity} FINAL WHERE is_deleted = 0"
                )
            )
        except ClickHouseError:
            silver_n = -1

        parity = "[green]OK[/green]" if silver_n == pg_n else "[yellow]SYNCING[/yellow]"
        table.add_row(
            entity,
            str(pg_n),
            str(bronze_n) if bronze_n >= 0 else "N/A",
            str(silver_n) if silver_n >= 0 else "N/A",
            parity,
        )

    console.print(table)

    try:
        dlq_n = int(ch.command("SELECT count() FROM bronze.bronze_dlq"))
        dlq_style = "green" if dlq_n == 0 else "bold red"
        console.print(f"\n[{dlq_style}]DLQ (bronze.bronze_dlq): {dlq_n} mensagens com erro[/{dlq_style}]")
    except ClickHouseError:
        console.print("\n[dim]DLQ (bronze.bronze_dlq): ainda nao criada (rode 'make dbt-run').[/dim]")

    try:
        rows = ch.query(
            """
            SELECT
                produto_nome,
                qtd_itens_ativos,
                qtd_unidades,
                receita_liquida
            FROM gold.gold_faturamento_produto
            ORDER BY receita_liquida DESC
            LIMIT 5
            """
        ).result_rows
        if rows:
            gold_tbl = Table(title="Top 5 Produtos por Receita Liquida (gold.gold_faturamento_produto)")
            gold_tbl.add_column("Produto", style="cyan")
            gold_tbl.add_column("Itens Ativos", justify="right")
            gold_tbl.add_column("Unidades", justify="right")
            gold_tbl.add_column("Receita Liquida (R$)", justify="right", style="green")
            for r in rows:
                gold_tbl.add_row(str(r[0]), str(r[1]), str(r[2]), f"{float(r[3]):,.2f}")
            console.print("\n", gold_tbl)
    except ClickHouseError as exc:
        console.print(f"\n[dim]Gold ainda nao disponivel ({exc}).[/dim]")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
