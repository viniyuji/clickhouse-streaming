#!/usr/bin/env bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    -- =========================================================================
    -- 1. Tabelas de dominio (clientes, produtos, vendas, venda_itens)
    -- =========================================================================
    CREATE TABLE IF NOT EXISTS public.clientes (
        id BIGSERIAL PRIMARY KEY,
        nome VARCHAR(255) NOT NULL,
        documento VARCHAR(32) NOT NULL UNIQUE
    );

    CREATE TABLE IF NOT EXISTS public.produtos (
        id BIGSERIAL PRIMARY KEY,
        nome VARCHAR(255) NOT NULL,
        cod_barras VARCHAR(64) NOT NULL UNIQUE
    );

    CREATE TABLE IF NOT EXISTS public.vendas (
        id BIGSERIAL PRIMARY KEY,
        cliente_id BIGINT NOT NULL REFERENCES public.clientes(id),
        data_venda TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );

    CREATE TABLE IF NOT EXISTS public.venda_itens (
        id BIGSERIAL PRIMARY KEY,
        venda_id BIGINT NOT NULL REFERENCES public.vendas(id) ON DELETE CASCADE,
        produto_id BIGINT NOT NULL REFERENCES public.produtos(id),
        valor NUMERIC(12, 2) NOT NULL,
        desconto NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        quantidade INTEGER NOT NULL,
        status VARCHAR(32) NOT NULL
    );

    -- Indices auxiliares para o gerador e consultas transacionais
    CREATE INDEX IF NOT EXISTS idx_vendas_cliente_id ON public.vendas(cliente_id);
    CREATE INDEX IF NOT EXISTS idx_vendas_data_venda ON public.vendas(data_venda);
    CREATE INDEX IF NOT EXISTS idx_venda_itens_venda_id ON public.venda_itens(venda_id);
    CREATE INDEX IF NOT EXISTS idx_venda_itens_produto_id ON public.venda_itens(produto_id);
    CREATE INDEX IF NOT EXISTS idx_venda_itens_status ON public.venda_itens(status);

    -- =========================================================================
    -- 2. Configuracao de CDC (REPLICA IDENTITY FULL + Publication + Role)
    -- =========================================================================
    -- REPLICA IDENTITY FULL garante envio de todas as colunas em UPDATE/DELETE
    -- para o SMT ExtractNewRecordState (delete.handling.mode=rewrite).
    ALTER TABLE public.clientes REPLICA IDENTITY FULL;
    ALTER TABLE public.produtos REPLICA IDENTITY FULL;
    ALTER TABLE public.vendas REPLICA IDENTITY FULL;
    ALTER TABLE public.venda_itens REPLICA IDENTITY FULL;

    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${POSTGRES_DEBEZIUM_USER}') THEN
            CREATE ROLE ${POSTGRES_DEBEZIUM_USER} WITH LOGIN REPLICATION PASSWORD '${POSTGRES_DEBEZIUM_PASSWORD}';
        END IF;
    END
    \$\$;

    GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO ${POSTGRES_DEBEZIUM_USER};
    GRANT USAGE ON SCHEMA public TO ${POSTGRES_DEBEZIUM_USER};
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO ${POSTGRES_DEBEZIUM_USER};
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO ${POSTGRES_DEBEZIUM_USER};

    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
            CREATE PUBLICATION dbz_publication FOR TABLE
                public.clientes,
                public.produtos,
                public.vendas,
                public.venda_itens;
        END IF;
    END
    \$\$;
EOSQL
