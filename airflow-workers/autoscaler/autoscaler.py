"""Autoscaler dos workers Celery da Calango.

A cada INTERVALO_S segundos:

1. Mede a demanda no banco de metadados do Airflow: tasks em ``queued`` + ``running``.
2. Calcula os workers desejados (``politica.workers_desejados``) e decide com a janela de
   estabilização (``politica.Estabilizador``).
3. Aplica:
   - aumentar: primeiro reaproveita workers que estavam sendo drenados (``add_consumer``);
     se faltar, cria novos com ``docker compose up -d --no-recreate --scale``.
   - diminuir: escolhe os workers mais ociosos e os DRENA (``cancel_consumer``): eles param de
     pegar tasks novas, mas terminam as que já estão rodando. Nada é interrompido.
4. Remove (``docker stop`` + ``docker rm``) os workers drenados que já não têm task ativa.

Uma linha de log por rodada, no formato ``chave=valor``, para virar evidência e gráfico.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import time
from dataclasses import dataclass

import psycopg2

from politica import Estabilizador, workers_desejados

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S", stream=sys.stdout
)
log = logging.getLogger("autoscaler")

DSN = os.environ["META_DB_DSN"]
CONCORRENCIA = int(os.getenv("WORKER_CONCURRENCY", "2"))
MINIMO = int(os.getenv("MIN_WORKERS", "1"))
MAXIMO = int(os.getenv("MAX_WORKERS", "5"))
INTERVALO_S = float(os.getenv("INTERVALO_S", "10"))
JANELA_REDUCAO_S = float(os.getenv("JANELA_REDUCAO_S", "60"))
COMPOSE_DIR = os.environ["COMPOSE_DIR"]
COMPOSE_FILE = os.path.join(COMPOSE_DIR, os.getenv("COMPOSE_FILE_NAME", "docker-compose-workers-dynamic.yaml"))
PROJETO = os.getenv("COMPOSE_PROJECT", "calango-workers")
SERVICO = os.getenv("WORKER_SERVICE", "airflow-worker")
FILA = "default"
CELERY_APP = "airflow.providers.celery.executors.celery_executor.app"

SQL_DEMANDA = """
SELECT
    count(*) FILTER (WHERE state = 'queued')  AS queued,
    count(*) FILTER (WHERE state = 'running') AS running
FROM task_instance
WHERE state IN ('queued', 'running')
"""
SQL_RUNNING_POR_HOST = """
SELECT hostname, count(*) FROM task_instance WHERE state = 'running' GROUP BY hostname
"""


@dataclass
class Worker:
    """Container de worker do serviço."""

    id: str
    nome: str
    hostname: str


def sh(*args: str, timeout: float = 120) -> str:
    """Roda um comando e devolve o stdout (erro vira exceção com o stderr)."""
    env = {**os.environ, "PWD": COMPOSE_DIR}
    resultado = subprocess.run(
        list(args), capture_output=True, text=True, timeout=timeout, cwd=COMPOSE_DIR, env=env, check=False
    )
    if resultado.returncode != 0:
        raise RuntimeError(f"{' '.join(args[:4])}... falhou: {resultado.stderr.strip()[-400:]}")
    return resultado.stdout


def listar_workers() -> list[Worker]:
    """Containers em execução do serviço de worker, em ordem de criação."""
    saida = sh(
        "docker",
        "ps",
        "--filter",
        f"label=com.docker.compose.project={PROJETO}",
        "--filter",
        f"label=com.docker.compose.service={SERVICO}",
        "--format",
        "{{.ID}} {{.Names}} {{.CreatedAt}}",
    )
    linhas = sorted(saida.splitlines(), key=lambda s: s.split(" ", 2)[2])
    if not linhas:
        return []
    ids = [linha.split(" ", 1)[0] for linha in linhas]
    # Um único "docker inspect" para todos (o hostname é o nome do worker no Celery e no banco)
    hostnames = sh("docker", "inspect", "-f", "{{.Config.Hostname}}", *ids).split()
    return [
        Worker(cid, linha.split(" ", 2)[1], hostname)
        for cid, linha, hostname in zip(ids, linhas, hostnames, strict=True)
    ]


def medir_demanda(conn: psycopg2.extensions.connection) -> tuple[int, int, dict[str, int]]:
    """(queued, running, running por hostname) a partir do banco de metadados."""
    with conn.cursor() as cur:
        cur.execute(SQL_DEMANDA)
        queued, running = cur.fetchone()
        cur.execute(SQL_RUNNING_POR_HOST)
        por_host = {h: n for h, n in cur.fetchall() if h}
    return queued, running, por_host


def celery_no_worker(worker: Worker, *args: str) -> str:
    """Executa um comando celery dentro do próprio worker, direcionado só a ele."""
    return sh(
        "docker",
        "exec",
        worker.id,
        "celery",
        "--app",
        CELERY_APP,
        *args,
        "-d",
        f"celery@{worker.hostname}",
        timeout=60,
    )


def tasks_ativas(worker: Worker) -> int:
    """Quantas tasks o worker está executando agora (pergunta ao próprio Celery)."""
    saida = celery_no_worker(worker, "inspect", "active", "--json")
    dados = json.loads(saida.strip().splitlines()[-1])
    return sum(len(v or []) for v in dados.values())


def criar_workers(total: int) -> None:
    """Garante ``total`` containers do serviço sem recriar os que já existem."""
    sh(
        "docker",
        "compose",
        "-p",
        PROJETO,
        "-f",
        COMPOSE_FILE,
        "up",
        "-d",
        "--no-recreate",
        "--no-build",
        "--scale",
        f"{SERVICO}={total}",
        SERVICO,
        timeout=300,
    )


def remover(worker: Worker) -> None:
    """Para e remove um worker que já está sem tasks (o stop ainda é gracioso)."""
    sh("docker", "stop", "-t", "600", worker.id, timeout=660)
    sh("docker", "rm", worker.id)


def main() -> None:
    """Laço principal do autoscaler."""
    log.info(
        "autoscaler iniciado | min=%d max=%d concorrencia=%d intervalo=%.0fs janela_reducao=%.0fs",
        MINIMO,
        MAXIMO,
        CONCORRENCIA,
        INTERVALO_S,
        JANELA_REDUCAO_S,
    )
    estabilizador = Estabilizador(JANELA_REDUCAO_S)
    drenando: dict[str, Worker] = {}  # id do container -> worker que não consome mais a fila
    conn = None

    while True:
        try:
            if conn is None or conn.closed:
                conn = psycopg2.connect(DSN)
                conn.autocommit = True

            queued, running, por_host = medir_demanda(conn)
            demanda = queued + running
            workers = listar_workers()
            drenando = {cid: w for cid, w in drenando.items() if any(x.id == cid for x in workers)}
            ativos = [w for w in workers if w.id not in drenando]

            desejado = workers_desejados(demanda, CONCORRENCIA, MINIMO, MAXIMO)
            decisao = estabilizador.decidir(time.monotonic(), len(ativos), desejado)
            log.info(
                "demanda=%d queued=%d running=%d workers_ativos=%d drenando=%d desejado=%d acao=%s | %s",
                demanda,
                queued,
                running,
                len(ativos),
                len(drenando),
                desejado,
                decisao.acao,
                decisao.motivo,
            )

            if decisao.acao == "aumentar":
                faltam = decisao.alvo - len(ativos)
                # 1) reaproveita quem estava drenando: já está quente, entra na hora
                for w in list(drenando.values())[:faltam]:
                    celery_no_worker(w, "control", "add_consumer", FILA)
                    drenando.pop(w.id)
                    faltam -= 1
                    log.info("ESCALA+ worker %s voltou a consumir a fila (reaproveitado)", w.hostname)
                # 2) cria os que ainda faltam
                if faltam > 0:
                    total = len(workers) + faltam
                    criar_workers(total)
                    log.info("ESCALA+ %d worker(s) criado(s): containers do serviço = %d", faltam, total)

            elif decisao.acao == "diminuir":
                sobram = len(ativos) - decisao.alvo
                # Os mais ociosos primeiro; no empate, os mais novos (sort estável sobre a lista invertida)
                candidatos = sorted(reversed(ativos), key=lambda w: por_host.get(w.hostname, 0))
                for w in candidatos[:sobram]:
                    celery_no_worker(w, "control", "cancel_consumer", FILA)
                    drenando[w.id] = w
                    log.info(
                        "ESCALA- worker %s drenando: não pega tasks novas, termina as %d em execução",
                        w.hostname,
                        por_host.get(w.hostname, 0),
                    )

            # Remove quem terminou de drenar (nenhuma task ativa no Celery nem 'running' no banco)
            for cid, w in list(drenando.items()):
                if por_host.get(w.hostname, 0) == 0 and tasks_ativas(w) == 0:
                    remover(w)
                    drenando.pop(cid)
                    log.info("ESCALA- worker %s removido sem tasks em execução", w.hostname)

            # Garante o mínimo mesmo sem nenhum container (ex.: primeira subida)
            if not workers:
                criar_workers(MINIMO)
                log.info("ESCALA+ nenhum worker encontrado: criados %d (mínimo)", MINIMO)

        except Exception as exc:  # o autoscaler não pode morrer por um erro transitório
            log.warning("erro na rodada (tentará de novo): %s: %s", type(exc).__name__, exc)
            if conn is not None and not conn.closed:
                conn.close()
            conn = None

        time.sleep(INTERVALO_S)


if __name__ == "__main__":
    main()
