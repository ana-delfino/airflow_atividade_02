"""Política de escala: regras puras (sem Docker e sem banco), testadas em tests/test_politica.py.

Mesma métrica que o chart oficial do Airflow usa com o KEDA no Kubernetes:

    workers desejados = ceil((tasks queued + tasks running) / concorrência de cada worker)

limitado ao intervalo [mínimo, máximo] definido pela diretoria.

- Aumentar: imediato (o pico não pode esperar).
- Diminuir: só depois que a demanda ficou ABAIXO da capacidade, sem interrupção, durante toda a
  janela de estabilização, e para o MAIOR valor pedido nesse período (mesma ideia da
  "stabilization window" do HorizontalPodAutoscaler do Kubernetes).
  Isso evita o sobe-e-desce quando a fila oscila entre uma rodada de tasks e a próxima.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass


def workers_desejados(demanda: int, concorrencia: int, minimo: int, maximo: int) -> int:
    """Quantos workers dão conta da demanda, respeitando os limites.

    Args:
        demanda: Tasks em queued + running.
        concorrencia: Tasks simultâneas por worker (AIRFLOW__CELERY__WORKER_CONCURRENCY).
        minimo: Limite inferior de workers.
        maximo: Limite superior de workers.
    """
    if concorrencia < 1:
        raise ValueError(f"concorrência deve ser >= 1, recebido {concorrencia}")
    if not 0 <= minimo <= maximo:
        raise ValueError(f"limites inválidos: mínimo={minimo}, máximo={maximo}")
    necessario = math.ceil(max(demanda, 0) / concorrencia)
    return max(minimo, min(maximo, necessario))


@dataclass(frozen=True)
class Decisao:
    """Resultado de uma rodada do autoscaler."""

    alvo: int
    acao: str  # "aumentar", "diminuir" ou "manter"
    motivo: str


class Estabilizador:
    """Guarda os valores desejados recentes para decidir quando é seguro reduzir."""

    def __init__(self, janela_s: float) -> None:
        self.janela_s = janela_s
        # Valores desejados desde que a demanda ficou ABAIXO da capacidade atual, sem interrupção
        self._abaixo: deque[tuple[float, int]] = deque()

    def decidir(self, agora: float, atuais: int, desejado: int) -> Decisao:
        """Decide o alvo de workers a partir do valor desejado agora e do histórico."""
        if desejado > atuais:
            self._abaixo.clear()
            return Decisao(desejado, "aumentar", f"demanda pede {desejado} workers, há {atuais}")
        if desejado == atuais:
            self._abaixo.clear()
            return Decisao(atuais, "manter", "capacidade adequada")

        self._abaixo.append((agora, desejado))
        abaixo_ha = agora - self._abaixo[0][0]
        if abaixo_ha < self.janela_s:
            return Decisao(
                atuais, "manter", f"demanda abaixo da capacidade há {abaixo_ha:.0f}s (reduz após {self.janela_s:.0f}s)"
            )
        alvo = max(d for _, d in self._abaixo)  # o maior pedido do período: não reduz demais
        self._abaixo.clear()  # recomeça a contagem a partir da nova capacidade
        return Decisao(alvo, "diminuir", f"demanda ficou em até {alvo} workers por {abaixo_ha:.0f}s")
