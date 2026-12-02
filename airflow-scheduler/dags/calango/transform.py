"""Regras puras: convertem o retorno da API nas linhas das tabelas do calango_dw.

Não dependem de Airflow nem de banco, por isso são testadas em ``tests/test_transform.py``.
"""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal
from typing import Any

# Campos que nunca devem ser gravados (a FakeStore devolve a senha do usuário em texto puro).
CAMPOS_SENSIVEIS = {"password"}


def sem_campos_sensiveis(registro: dict[str, Any]) -> dict[str, Any]:
    """Remove campos sensíveis do registro antes de gravar o payload."""
    return {k: v for k, v in registro.items() if k not in CAMPOS_SENSIVEIS}


def linhas_usuarios(dados: list[dict[str, Any]]) -> list[tuple]:
    """(user_id, username, email, nome, cidade, payload) por usuário."""
    linhas = []
    for u in dados:
        nome = u.get("name") or {}
        nome_completo = " ".join(p for p in (nome.get("firstname"), nome.get("lastname")) if p) or None
        cidade = (u.get("address") or {}).get("city")
        linhas.append((int(u["id"]), u.get("username"), u.get("email"), nome_completo, cidade, sem_campos_sensiveis(u)))
    return linhas


def linhas_produtos(dados: list[dict[str, Any]]) -> list[tuple]:
    """(product_id, titulo, categoria, preco, payload) por produto. Preço arredondado a 2 casas."""
    linhas = []
    for p in dados:
        preco = p.get("price")
        preco_dec = None if preco is None else Decimal(str(preco)).quantize(Decimal("0.01"), ROUND_HALF_UP)
        linhas.append((int(p["id"]), p.get("title"), p.get("category"), preco_dec, p))
    return linhas


def linhas_carrinhos(dados: list[dict[str, Any]]) -> tuple[list[tuple], list[tuple]]:
    """Separa carrinhos e itens.

    Returns:
        (carrinhos, itens): carrinhos = (cart_id, user_id, data_venda, qtd_itens, payload);
        itens = (cart_id, product_id, quantidade). O mesmo produto repetido no carrinho é somado.
    """
    carrinhos, itens = [], []
    for c in dados:
        cart_id = int(c["id"])
        quantidades: dict[int, int] = {}
        for item in c.get("products") or []:
            pid = int(item["productId"])
            quantidades[pid] = quantidades.get(pid, 0) + int(item.get("quantity", 0))
        carrinhos.append((cart_id, c.get("userId"), c.get("date"), sum(quantidades.values()), c))
        itens.extend((cart_id, pid, qtd) for pid, qtd in quantidades.items())
    return carrinhos, itens
