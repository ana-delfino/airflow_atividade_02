"""# Calango Investimentos · Captura do marketplace

Captura **usuários**, **produtos** e **carrinhos (vendas)** da API do marketplace
(FakeStore API) e grava no banco `calango_dw`.

- As 3 capturas são independentes e rodam **em paralelo**: com o CeleryExecutor cada uma
  pode cair num worker diferente.
- Cada captura simula um tempo de processamento (`tempo_processamento_s`, padrão 20s),
  usado para gerar carga no teste de escala automática.
- `conferir_carga` recebe os resumos por XCom (só contagens e nome do worker) e confere
  com o que foi gravado no banco.

Disparo manual com outro tempo de processamento: **Trigger DAG w/ config**
`{"tempo_processamento_s": 5}`.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param

ENTIDADES = ("usuarios", "produtos", "carrinhos")


@dag(
    dag_id="calango_captura_marketplace",
    description="Captura paralela de usuários, produtos e carrinhos da API do marketplace",
    schedule="0 * * * *",  # de hora em hora: os relatórios de venda chegam à área de crédito no mesmo dia
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=10,  # permite o pico (várias execuções ao mesmo tempo)
    params={
        "tempo_processamento_s": Param(
            20, type="integer", minimum=0, maximum=600, description="Processamento simulado de cada captura"
        )
    },
    default_args={
        "owner": "engenharia-dados",
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=15),
    },
    tags=["calango", "marketplace", "celery"],
    doc_md=__doc__,
)
def calango_captura_marketplace() -> None:
    """Captura paralela (users, products, carts) seguida da conferência da carga."""

    @task
    def capturar(entidade: str, **context: Any) -> dict[str, Any]:
        """Busca a entidade na API, simula o processamento e grava no calango_dw.

        Returns:
            Resumo pequeno (vai para o XCom): entidade, quantidade, worker e duração.
        """
        import socket
        import time

        from calango import api, db

        worker = socket.gethostname()
        inicio = pendulum.now("America/Sao_Paulo")
        print(f"[{entidade}] iniciando no worker {worker}")

        dados = api.buscar(entidade)

        segundos = int(context["params"]["tempo_processamento_s"])
        print(f"[{entidade}] simulando processamento por {segundos}s")
        time.sleep(segundos)

        fim = pendulum.now("America/Sao_Paulo")
        qtd = db.gravar(entidade, context["run_id"], dados, worker, inicio, fim)
        print(f"[{entidade}] {qtd} registros gravados por {worker}")
        return {
            "entidade": entidade,
            "qtd": qtd,
            "worker": worker,
            "duracao_s": round((fim - inicio).total_seconds(), 1),
        }

    @task
    def conferir_carga(resumos: list[dict[str, Any]], **context: Any) -> dict[str, Any]:
        """Confere se o banco tem exatamente o que cada captura informou ter gravado."""
        from calango import db

        gravado = db.contar_por_execucao(context["run_id"])
        problemas = [
            f"{r['entidade']}: captura informou {r['qtd']}, tabela tem {gravado['tabelas'].get(r['entidade'])}"
            for r in resumos
            if gravado["tabelas"].get(r["entidade"]) != r["qtd"]
        ]
        for r in resumos:
            print(f"{r['entidade']:<10} {r['qtd']:>4} registros  worker={r['worker']}  {r['duracao_s']}s")
        if problemas:
            raise ValueError("Carga inconsistente: " + "; ".join(problemas))
        workers = sorted({r["worker"] for r in resumos})
        print(f"Carga conferida. Workers usados nesta execução: {', '.join(workers)}")
        return {"totais": {r["entidade"]: r["qtd"] for r in resumos}, "workers": workers}

    resumos = [capturar.override(task_id=f"capturar_{e}")(e) for e in ENTIDADES]
    conferir_carga(resumos)


calango_captura_marketplace()
