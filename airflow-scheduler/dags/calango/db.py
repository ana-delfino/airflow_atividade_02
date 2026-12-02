"""Gravação no banco da Calango (connection ``postgres_dw``)."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from calango import transform

log = logging.getLogger(__name__)

CONN_ID = "postgres_dw"


def _conexao() -> Any:
    """Abre uma conexão psycopg2 a partir da connection do Airflow."""
    # Import aqui dentro: o scheduler lê o arquivo da DAG o tempo todo e não precisa do provider.
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=CONN_ID).get_conn()


def gravar(
    entidade: str, run_id: str, dados: list[dict[str, Any]], worker: str, inicio: datetime, fim: datetime
) -> int:
    """Grava a foto de uma entidade para a execução ``run_id``, numa única transação.

    Apaga as linhas da mesma execução antes de inserir: reprocessar a execução não duplica.

    Returns:
        Quantidade de registros gravados na tabela principal da entidade.
    """
    from psycopg2.extras import Json, execute_values

    conn = _conexao()
    try:
        with conn, conn.cursor() as cur:
            if entidade == "usuarios":
                linhas = transform.linhas_usuarios(dados)
                _substituir(cur, "usuarios", run_id)
                execute_values(
                    cur,
                    "INSERT INTO usuarios (run_id, user_id, username, email, nome, cidade, payload) VALUES %s",
                    [(run_id, *linha[:-1], Json(linha[-1])) for linha in linhas],
                )
            elif entidade == "produtos":
                linhas = transform.linhas_produtos(dados)
                _substituir(cur, "produtos", run_id)
                execute_values(
                    cur,
                    "INSERT INTO produtos (run_id, product_id, titulo, categoria, preco, payload) VALUES %s",
                    [(run_id, *linha[:-1], Json(linha[-1])) for linha in linhas],
                )
            elif entidade == "carrinhos":
                linhas, itens = transform.linhas_carrinhos(dados)
                _substituir(cur, "carrinhos", run_id)
                _substituir(cur, "carrinho_itens", run_id)
                execute_values(
                    cur,
                    "INSERT INTO carrinhos (run_id, cart_id, user_id, data_venda, qtd_itens, payload) VALUES %s",
                    [(run_id, *linha[:-1], Json(linha[-1])) for linha in linhas],
                )
                if itens:
                    execute_values(
                        cur,
                        "INSERT INTO carrinho_itens (run_id, cart_id, product_id, quantidade) VALUES %s",
                        [(run_id, *item) for item in itens],
                    )
            else:
                raise ValueError(f"Entidade desconhecida: {entidade!r}")

            cur.execute(
                """
                INSERT INTO controle_coletas (run_id, entidade, qtd_registros, worker, inicio, fim)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id, entidade) DO UPDATE
                SET qtd_registros = EXCLUDED.qtd_registros, worker = EXCLUDED.worker,
                    inicio = EXCLUDED.inicio, fim = EXCLUDED.fim
                """,
                (run_id, entidade, len(linhas), worker, inicio, fim),
            )
    finally:
        conn.close()
    log.info("%s: %d linhas gravadas (run_id=%s)", entidade, len(linhas), run_id)
    return len(linhas)


def contar_por_execucao(run_id: str) -> dict[str, int]:
    """Quantidade de linhas gravadas por entidade para a execução (usado na conferência final)."""
    conn = _conexao()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT entidade, qtd_registros FROM controle_coletas WHERE run_id = %s", (run_id,))
            controle = dict(cur.fetchall())
            reais = {}
            for entidade in ("usuarios", "produtos", "carrinhos"):
                cur.execute(f"SELECT count(*) FROM {entidade} WHERE run_id = %s", (run_id,))
                reais[entidade] = cur.fetchone()[0]
    finally:
        conn.close()
    return {"controle": controle, "tabelas": reais}


def _substituir(cur: Any, tabela: str, run_id: str) -> None:
    """Remove as linhas da execução (a tabela vem de uma lista fixa, nunca do usuário)."""
    cur.execute(f"DELETE FROM {tabela} WHERE run_id = %s", (run_id,))
