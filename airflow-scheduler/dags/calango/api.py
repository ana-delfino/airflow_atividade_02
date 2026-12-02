"""Cliente da API do marketplace (representada pela FakeStore API)."""

from __future__ import annotations

import logging
import os
from typing import Any

import requests

log = logging.getLogger(__name__)

BASE_URL = os.getenv("FAKESTORE_API_URL", "https://fakestoreapi.com").rstrip("/")
TIMEOUT_S = (5, 30)  # (conexão, leitura)
HEADERS = {"Accept": "application/json", "User-Agent": "calango-pipeline/1.0"}

# Entidade do pipeline -> endpoint da API
ENDPOINTS = {"usuarios": "users", "produtos": "products", "carrinhos": "carts"}


class ApiIndisponivelError(Exception):
    """API fora do ar, lenta ou com resposta fora do esperado (transitório: o Airflow faz retry)."""


def buscar(entidade: str) -> list[dict[str, Any]]:
    """Busca todos os registros de uma entidade (usuarios, produtos ou carrinhos).

    Args:
        entidade: Chave de ``ENDPOINTS``.

    Returns:
        Lista de registros exatamente como a API devolveu.

    Raises:
        ApiIndisponivelError: Erro de rede, HTTP >= 400, corpo que não é JSON ou não é uma
            lista não vazia.
    """
    url = f"{BASE_URL}/{ENDPOINTS[entidade]}"
    log.info("GET %s", url)
    try:
        resposta = requests.get(url, timeout=TIMEOUT_S, headers=HEADERS)
    except requests.RequestException as exc:
        raise ApiIndisponivelError(
            f"Falha de rede ao consultar a API (GET {url}: {type(exc).__name__}). "
            "A task será retentada automaticamente."
        ) from exc

    if resposta.status_code >= 400:
        raise ApiIndisponivelError(
            f"A API respondeu HTTP {resposta.status_code} (GET {url}, resposta: {resposta.text[:120]!r}). "
            "A task será retentada automaticamente."
        )
    try:
        dados = resposta.json()
    except ValueError as exc:
        raise ApiIndisponivelError(
            f"A API respondeu HTTP {resposta.status_code}, mas o corpo não é JSON (GET {url}, "
            f"início: {resposta.text[:120]!r}). A task será retentada automaticamente."
        ) from exc

    if not isinstance(dados, list) or not dados:
        raise ApiIndisponivelError(
            f"A API devolveu {type(dados).__name__} vazio ou fora do formato esperado (GET {url}). "
            "A task será retentada automaticamente."
        )
    log.info("%s: %d registros recebidos", entidade, len(dados))
    return dados
