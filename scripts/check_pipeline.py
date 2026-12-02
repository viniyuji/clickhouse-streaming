#!/usr/bin/env python3
"""Inspect end-to-end pipeline status and exact financial parity (PostgreSQL -> Debezium -> ClickHouse)."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from decimal import Decimal

import clickhouse_connect
import psycopg
from clickhouse_connect.driver.exceptions import ClickHouseError
from dotenv import load_dotenv
from rich.console import Console
from rich.table import Table

console = Console()


def get_pg_metrics() -> tuple[dict[str, int], Decimal]:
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
        cur.execute(
            """
            SELECT COALESCE(SUM((valor - desconto) * quantidade), 0.00)
            FROM public.venda_itens
            WHERE status IN ('CONFIRMADO', 'PENDENTE')
            """
        )
        active_net_rev = Decimal(str(cur.fetchone()[0])).quantize(Decimal("0.01"))
    return counts, active_net_rev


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
        return f"ERROR ({exc})"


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

    pg_counts, pg_active_rev = get_pg_metrics()
    ch = get_ch_client()

    table = Table(title="Data Parity: PostgreSQL vs ClickHouse (Bronze / Silver)")
    table.add_column("Entity", style="cyan")
    table.add_column("PostgreSQL (current)", justify="right", style="white")
    table.add_column("CH Bronze (CDC events)", justify="right", style="yellow")
    table.add_column("CH Silver FINAL (active)", justify="right", style="green")
    table.add_column("Parity", justify="center")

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
        console.print(f"\n[{dlq_style}]DLQ (bronze.bronze_dlq): {dlq_n} error messages[/{dlq_style}]")
    except ClickHouseError:
        console.print("\n[dim]DLQ (bronze.bronze_dlq): not created yet (run 'make dbt-run').[/dim]")

    try:
        gold_items = int(
            ch.command("SELECT count() FROM gold.gold_vendas_detalhadas FINAL WHERE is_deleted = 0")
        )
        items_tag = (
            "[green]OK[/green]" if gold_items == pg_counts["venda_itens"] else "[yellow]SYNCING[/yellow]"
        )
        console.print(
            f"[bold cyan]Gold Join Parity (gold.gold_vendas_detalhadas FINAL):[/bold cyan] "
            f"Postgres={pg_counts['venda_itens']} | ClickHouse={gold_items} -> {items_tag}"
        )
    except ClickHouseError as exc:
        console.print(f"[dim]Gold join parity unavailable ({exc}).[/dim]")

    try:
        ch_rev_raw = ch.command(
            "SELECT coalesce(sum(receita_liquida), 0) FROM gold.gold_faturamento_produto_dia"
        )
        ch_active_rev = Decimal(str(ch_rev_raw)).quantize(Decimal("0.01"))
        rev_ok = ch_active_rev == pg_active_rev
        rev_tag = "[green]EXACT MATCH[/green]" if rev_ok else "[yellow]SYNCING[/yellow]"
        console.print(
            f"[bold cyan]Active Net Revenue Parity (gold.gold_faturamento_produto_dia):[/bold cyan] "
            f"Postgres={pg_active_rev:,.2f} | ClickHouse={ch_active_rev:,.2f} -> {rev_tag}"
        )
    except ClickHouseError as exc:
        console.print(f"[dim]Gold revenue parity unavailable ({exc}).[/dim]")

    try:
        rows = ch.query(
            """
            SELECT
                data_venda_dia,
                produto_id,
                anyLast(produto_nome) AS produto_nome,
                sum(qtd_itens_ativos) AS qtd_itens_ativos,
                sum(qtd_unidades) AS qtd_unidades,
                sum(receita_liquida) AS receita_liquida
            FROM gold.gold_faturamento_produto_dia
            GROUP BY data_venda_dia, produto_id
            HAVING qtd_itens_ativos > 0
            ORDER BY data_venda_dia DESC, receita_liquida DESC
            LIMIT 5
            """
        ).result_rows
        if rows:
            gold_tbl = Table(
                title="Top 5 Daily Product Revenue (gold.gold_faturamento_produto_dia)"
            )
            gold_tbl.add_column("Date", style="white")
            gold_tbl.add_column("Product", style="cyan")
            gold_tbl.add_column("Active Items", justify="right")
            gold_tbl.add_column("Units", justify="right")
            gold_tbl.add_column("Net Revenue (BRL)", justify="right", style="green")
            for r in rows:
                gold_tbl.add_row(str(r[0]), str(r[2]), str(r[3]), str(r[4]), f"{float(r[5]):,.2f}")
            console.print("\n", gold_tbl)
    except ClickHouseError as exc:
        console.print(f"\n[dim]Gold layer not available yet ({exc}).[/dim]")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
