"""Gráfico demanda x workers a partir do log do autoscaler.

Dois painéis com o mesmo eixo de tempo (sem eixo duplo): em cima as tasks na fila e em execução,
embaixo os workers ativos com os limites mínimo e máximo.

Uso (requer matplotlib):
    python scripts/grafico_autoscaler.py evidencias/16_autoscaler_log_pico.txt \
        evidencias/img/14_grafico_escala_automatica.png
"""

from __future__ import annotations

import re
import sys
from datetime import datetime

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator

PADRAO = re.compile(r"(\S+ \S+) \| demanda=\d+ queued=(\d+) running=(\d+) workers_ativos=(\d+)")
TEXTO, TEXTO_2, GRADE = "#191919", "#666666", "#e6e6e6"
AZUL, LARANJA = "#257de0", "#f47230"


def ler_log(caminho: str) -> tuple[list[datetime], list[int], list[int], list[int]]:
    """Extrai (horário, queued, running, workers ativos) de cada rodada do autoscaler."""
    horas, fila, execucao, workers = [], [], [], []
    with open(caminho, encoding="utf-8") as arquivo:
        for linha in arquivo:
            if m := PADRAO.match(linha):
                horas.append(datetime.strptime(m[1], "%Y-%m-%d %H:%M:%S"))
                fila.append(int(m[2]))
                execucao.append(int(m[3]))
                workers.append(int(m[4]))
    return horas, fila, execucao, workers


def main(log: str, saida: str) -> None:
    """Desenha e salva o gráfico."""
    horas, fila, execucao, workers = ler_log(log)
    plt.rcParams.update(
        {
            "font.size": 10,
            "axes.edgecolor": GRADE,
            "axes.labelcolor": TEXTO_2,
            "xtick.color": TEXTO_2,
            "ytick.color": TEXTO_2,
        }
    )
    fig, (demanda, capacidade) = plt.subplots(
        2, 1, figsize=(10, 5.6), sharex=True, gridspec_kw={"height_ratios": [1.2, 1], "hspace": 0.35}
    )
    for eixo in (demanda, capacidade):
        eixo.grid(axis="y", color=GRADE, lw=0.8)
        eixo.set_axisbelow(True)
        for lado in ("top", "right"):
            eixo.spines[lado].set_visible(False)

    demanda.plot(horas, fila, color=LARANJA, lw=2, drawstyle="steps-post", label="Na fila (queued)")
    demanda.plot(horas, execucao, color=AZUL, lw=2, drawstyle="steps-post", label="Em execução (running)")
    demanda.set_title("Demanda: tasks no banco de metadados", loc="left", color=TEXTO, fontsize=11, fontweight="bold")
    demanda.legend(frameon=False, loc="upper right", labelcolor=TEXTO)
    demanda.set_ylabel("tasks")
    demanda.yaxis.set_major_locator(MaxNLocator(integer=True))

    capacidade.plot(horas, workers, color=AZUL, lw=2, drawstyle="steps-post")
    x_rotulo = horas[int(len(horas) * 0.72)]
    for y, rotulo in ((5, "máximo 5"), (1, "mínimo 1")):
        capacidade.axhline(y, color=TEXTO_2, lw=1, ls=(0, (4, 3)))
        capacidade.text(x_rotulo, y + 0.12, rotulo, color=TEXTO_2, ha="center", va="bottom", fontsize=9)
    capacidade.set_title(
        "Capacidade: workers ativos (decidido pelo autoscaler)", loc="left", color=TEXTO, fontsize=11, fontweight="bold"
    )
    capacidade.set_ylim(0, 5.8)
    capacidade.set_yticks(range(6))
    capacidade.set_ylabel("workers")
    capacidade.set_xlabel("horário (Brasília)")
    capacidade.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))

    fig.savefig(saida, dpi=150, bbox_inches="tight", facecolor="white")
    print(f"gráfico salvo em {saida} ({len(horas)} rodadas)")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
