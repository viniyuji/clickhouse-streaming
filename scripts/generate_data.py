#!/usr/bin/env python3
"""Gerador de dados sinteticos (Faker pt_BR) para PostgreSQL com suporte a carga inicial e streaming CDC."""

from __future__ import annotations

import argparse
import os
import random
import signal
import sys
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import psycopg
from dotenv import load_dotenv
from faker import Faker
from rich.console import Console
from rich.table import Table

console = Console()

PRODUCT_CATEGORIES = [
    "Notebook",
    "Smartphone",
    "Fone Bluetooth",
    "Monitor 4K",
    "Teclado Mecanico",
    "Mouse Sem Fio",
    "Cadeira Ergonomica",
    "Cafeteira Expresso",
    "Mochila Executiva",
    "SSD NVMe 1TB",
    "Webcam Full HD",
    "Smartwatch",
    "Tablet",
    "Caixa de Som",
    "Hub USB-C",
]

PRODUCT_ADJECTIVES = [
    "Pro",
    "Ultra",
    "Essential",
    "Plus",
    "Air",
    "Max",
    "Studio",
    "Compact",
    "Prime",
    "Turbo",
]

ITEM_STATUS_INITIAL = ["PENDENTE", "CONFIRMADO", "CONFIRMADO", "CONFIRMADO"]
ITEM_STATUS_TRANSITIONS = {
    "PENDENTE": ["CONFIRMADO", "CANCELADO"],
    "CONFIRMADO": ["CANCELADO", "DEVOLVIDO"],
    "CANCELADO": ["CANCELADO"],
    "DEVOLVIDO": ["DEVOLVIDO"],
}


@dataclass
class Stats:
    inserts: dict[str, int] = field(
        default_factory=lambda: {"clientes": 0, "produtos": 0, "vendas": 0, "venda_itens": 0}
    )
    updates: dict[str, int] = field(
        default_factory=lambda: {"clientes": 0, "produtos": 0, "vendas": 0, "venda_itens": 0}
    )
    deletes: dict[str, int] = field(
        default_factory=lambda: {"clientes": 0, "produtos": 0, "vendas": 0, "venda_itens": 0}
    )

    def print_summary(self, title: str = "Resumo de Operacoes CDC") -> None:
        table = Table(title=title)
        table.add_column("Tabela", style="cyan")
        table.add_column("INSERT", justify="right", style="green")
        table.add_column("UPDATE", justify="right", style="yellow")
        table.add_column("DELETE", justify="right", style="red")
        for tbl in ("clientes", "produtos", "vendas", "venda_itens"):
            table.add_row(
                tbl,
                str(self.inserts[tbl]),
                str(self.updates[tbl]),
                str(self.deletes[tbl]),
            )
        console.print(table)


def get_connection() -> psycopg.Connection:
    load_dotenv()
    conninfo = (
        f"host={os.getenv('POSTGRES_HOST', 'localhost')} "
        f"port={os.getenv('POSTGRES_PORT', '5432')} "
        f"dbname={os.getenv('POSTGRES_DB', 'vendas_db')} "
        f"user={os.getenv('POSTGRES_USER', 'postgres')} "
        f"password={os.getenv('POSTGRES_PASSWORD', 'postgres_secret')}"
    )
    return psycopg.connect(conninfo, autocommit=False)


def make_product_name(fake: Faker) -> str:
    category = random.choice(PRODUCT_CATEGORIES)
    adjective = random.choice(PRODUCT_ADJECTIVES)
    brand = fake.company().split()[0].rstrip(",")
    return f"{category} {brand} {adjective}"


def insert_cliente(cur: psycopg.Cursor, fake: Faker, stats: Stats) -> int:
    for _ in range(10):
        documento = fake.cpf() if random.random() < 0.8 else fake.cnpj()
        nome = fake.name()
        cur.execute(
            """
            INSERT INTO public.clientes (nome, documento)
            VALUES (%s, %s)
            ON CONFLICT (documento) DO NOTHING
            RETURNING id
            """,
            (nome, documento),
        )
        row = cur.fetchone()
        if row is not None:
            stats.inserts["clientes"] += 1
            return int(row[0])
    raise RuntimeError("Nao foi possivel gerar documento unico para cliente.")


def insert_produto(cur: psycopg.Cursor, fake: Faker, stats: Stats) -> int:
    for _ in range(10):
        nome = make_product_name(fake)
        cod_barras = fake.ean13()
        cur.execute(
            """
            INSERT INTO public.produtos (nome, cod_barras)
            VALUES (%s, %s)
            ON CONFLICT (cod_barras) DO NOTHING
            RETURNING id
            """,
            (nome, cod_barras),
        )
        row = cur.fetchone()
        if row is not None:
            stats.inserts["produtos"] += 1
            return int(row[0])
    raise RuntimeError("Nao foi possivel gerar cod_barras unico para produto.")


def insert_venda_com_itens(
    cur: psycopg.Cursor,
    cliente_ids: list[int],
    produto_ids: list[int],
    stats: Stats,
    data_venda: datetime | None = None,
) -> tuple[int, list[int]]:
    cliente_id = random.choice(cliente_ids)
    ts = data_venda or datetime.now(UTC)

    cur.execute(
        """
        INSERT INTO public.vendas (cliente_id, data_venda)
        VALUES (%s, %s)
        RETURNING id
        """,
        (cliente_id, ts),
    )
    venda_id = int(cur.fetchone()[0])
    stats.inserts["vendas"] += 1

    num_itens = random.randint(1, 5)
    item_ids: list[int] = []
    chosen_products = random.sample(produto_ids, k=min(num_itens, len(produto_ids)))

    for produto_id in chosen_products:
        valor = Decimal(str(round(random.uniform(25.0, 2500.0), 2)))
        desconto_pct = random.choice([0.0, 0.0, 0.05, 0.10, 0.15])
        desconto = (valor * Decimal(str(desconto_pct))).quantize(Decimal("0.01"))
        quantidade = random.randint(1, 5)
        status = random.choice(ITEM_STATUS_INITIAL)

        cur.execute(
            """
            INSERT INTO public.venda_itens (venda_id, produto_id, valor, desconto, quantidade, status)
            VALUES (%s, %s, %s, %s, %s, %s)
            RETURNING id
            """,
            (venda_id, produto_id, valor, desconto, quantidade, status),
        )
        item_ids.append(int(cur.fetchone()[0]))
        stats.inserts["venda_itens"] += 1

    return venda_id, item_ids


def load_existing_ids(cur: psycopg.Cursor, table_name: str) -> list[int]:
    cur.execute(f"SELECT id FROM public.{table_name} ORDER BY id")
    return [int(row[0]) for row in cur.fetchall()]


def run_seed(args: argparse.Namespace, fake: Faker) -> None:
    stats = Stats()
    console.print(
        f"[bold cyan]Iniciando carga inicial (seed):[/bold cyan] "
        f"{args.clientes} clientes, {args.produtos} produtos, {args.vendas} vendas..."
    )

    with get_connection() as conn:
        with conn.cursor() as cur:
            for _ in range(args.clientes):
                insert_cliente(cur, fake, stats)
            for _ in range(args.produtos):
                insert_produto(cur, fake, stats)

            cliente_ids = load_existing_ids(cur, "clientes")
            produto_ids = load_existing_ids(cur, "produtos")

            if not cliente_ids or not produto_ids:
                raise RuntimeError("Clientes e produtos precisam existir antes de gerar vendas.")

            now = datetime.now(UTC)
            for _ in range(args.vendas):
                # Distribui vendas nas ultimas 48h para popular agregacoes por hora/dia
                offset_seconds = random.randint(0, 48 * 3600)
                data_venda = now - timedelta(seconds=offset_seconds)
                insert_venda_com_itens(cur, cliente_ids, produto_ids, stats, data_venda=data_venda)

        conn.commit()

    stats.print_summary("Carga Inicial (Seed) Concluida")


def apply_random_mutation(
    cur: psycopg.Cursor,
    fake: Faker,
    stats: Stats,
) -> str:
    action = random.choices(
        ["update_item_status", "update_cliente", "update_produto", "delete_item"],
        weights=[0.55, 0.15, 0.15, 0.15],
        k=1,
    )[0]

    if action == "update_item_status":
        cur.execute(
            """
            SELECT id, status, valor
            FROM public.venda_itens
            WHERE status IN ('PENDENTE', 'CONFIRMADO')
            ORDER BY RANDOM()
            LIMIT 1
            """
        )
        row = cur.fetchone()
        if row:
            item_id, current_status, valor = int(row[0]), str(row[1]), Decimal(row[2])
            new_status = random.choice(ITEM_STATUS_TRANSITIONS[current_status])
            new_desconto = (
                (valor * Decimal("0.05")).quantize(Decimal("0.01"))
                if new_status == "CONFIRMADO"
                else Decimal("0.00")
            )
            cur.execute(
                """
                UPDATE public.venda_itens
                SET status = %s, desconto = %s
                WHERE id = %s
                """,
                (new_status, new_desconto, item_id),
            )
            stats.updates["venda_itens"] += 1
            return f"UPDATE venda_itens(id={item_id}: {current_status} -> {new_status})"

    elif action == "update_cliente":
        cur.execute("SELECT id FROM public.clientes ORDER BY RANDOM() LIMIT 1")
        row = cur.fetchone()
        if row:
            cliente_id = int(row[0])
            novo_nome = fake.name()
            cur.execute(
                "UPDATE public.clientes SET nome = %s WHERE id = %s",
                (novo_nome, cliente_id),
            )
            stats.updates["clientes"] += 1
            return f"UPDATE clientes(id={cliente_id}, nome='{novo_nome}')"

    elif action == "update_produto":
        cur.execute("SELECT id FROM public.produtos ORDER BY RANDOM() LIMIT 1")
        row = cur.fetchone()
        if row:
            produto_id = int(row[0])
            novo_nome = make_product_name(fake)
            cur.execute(
                "UPDATE public.produtos SET nome = %s WHERE id = %s",
                (novo_nome, produto_id),
            )
            stats.updates["produtos"] += 1
            return f"UPDATE produtos(id={produto_id}, nome='{novo_nome}')"

    elif action == "delete_item":
        cur.execute(
            """
            SELECT id
            FROM public.venda_itens
            WHERE status IN ('PENDENTE', 'CANCELADO')
            ORDER BY RANDOM()
            LIMIT 1
            """
        )
        row = cur.fetchone()
        if not row:
            cur.execute("SELECT id FROM public.venda_itens ORDER BY RANDOM() LIMIT 1")
            row = cur.fetchone()
        if row:
            item_id = int(row[0])
            cur.execute("DELETE FROM public.venda_itens WHERE id = %s", (item_id,))
            stats.deletes["venda_itens"] += 1
            return f"DELETE venda_itens(id={item_id})"

    return "NOOP"


def run_stream(args: argparse.Namespace, fake: Faker) -> None:
    stats = Stats()
    running = True

    def handle_signal(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False
        console.print("\n[yellow]Sinal de parada recebido. Encerrando gerador com seguranca...[/yellow]")

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    delay = 1.0 / max(args.rate, 0.1)
    max_events = args.max_events
    event_count = 0

    console.print(
        f"[bold green]Iniciando streaming CDC[/bold green] "
        f"(taxa={args.rate:.1f} ops/s, mutacoes={args.mutation_ratio * 100:.0f}%, "
        f"limite={'infinito' if max_events is None else max_events}). "
        f"Pressione Ctrl+C para parar."
    )

    with get_connection() as conn:
        with conn.cursor() as cur:
            cliente_ids = load_existing_ids(cur, "clientes")
            produto_ids = load_existing_ids(cur, "produtos")

            # Garante base minima caso o usuario rode stream antes de seed
            if len(cliente_ids) < 5:
                for _ in range(5 - len(cliente_ids)):
                    cliente_ids.append(insert_cliente(cur, fake, stats))
            if len(produto_ids) < 5:
                for _ in range(5 - len(produto_ids)):
                    produto_ids.append(insert_produto(cur, fake, stats))
            conn.commit()

        while running and (max_events is None or event_count < max_events):
            with conn.cursor() as cur:
                roll = random.random()
                if roll < args.mutation_ratio:
                    desc = apply_random_mutation(cur, fake, stats)
                elif roll < args.mutation_ratio + 0.08:
                    cid = insert_cliente(cur, fake, stats)
                    cliente_ids.append(cid)
                    desc = f"INSERT clientes(id={cid})"
                elif roll < args.mutation_ratio + 0.14:
                    pid = insert_produto(cur, fake, stats)
                    produto_ids.append(pid)
                    desc = f"INSERT produtos(id={pid})"
                else:
                    vid, items = insert_venda_com_itens(cur, cliente_ids, produto_ids, stats)
                    desc = f"INSERT vendas(id={vid}) + {len(items)} itens"

            conn.commit()
            event_count += 1
            console.print(f"[dim]#{event_count:04d}[/dim] {desc}")

            if running and (max_events is None or event_count < max_events):
                time.sleep(delay)

    stats.print_summary("Resumo do Streaming CDC")


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Gerador de dados Faker para PostgreSQL (clientes, produtos, vendas, venda_itens)."
    )
    parser.add_argument(
        "--mode",
        choices=["seed", "stream"],
        default="stream",
        help="Modo de execucao: 'seed' (carga inicial em lote) ou 'stream' (eventos continuos CDC).",
    )
    parser.add_argument("--clientes", type=int, default=30, help="Qtd de clientes no modo seed.")
    parser.add_argument("--produtos", type=int, default=20, help="Qtd de produtos no modo seed.")
    parser.add_argument("--vendas", type=int, default=50, help="Qtd de vendas no modo seed.")
    parser.add_argument(
        "--rate",
        type=float,
        default=2.0,
        help="Operacoes por segundo no modo stream (padrao: 2.0).",
    )
    parser.add_argument(
        "--mutation-ratio",
        type=float,
        default=0.25,
        help="Proporcao de eventos UPDATE/DELETE no modo stream (0.0 a 1.0, padrao: 0.25).",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Numero maximo de eventos no modo stream (padrao: ilimitado).",
    )
    parser.add_argument(
        "--random-seed",
        type=int,
        default=None,
        help="Seed opcional para reproducibilidade.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv or sys.argv[1:])
    fake = Faker("pt_BR")
    if args.random_seed is not None:
        random.seed(args.random_seed)
        Faker.seed(args.random_seed)

    if args.mode == "seed":
        run_seed(args, fake)
    else:
        run_stream(args, fake)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
