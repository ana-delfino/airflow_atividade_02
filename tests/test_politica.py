import pytest

from politica import Estabilizador, workers_desejados


@pytest.mark.parametrize(
    ("demanda", "esperado"),
    [
        (0, 1),  # sem demanda: fica no mínimo
        (1, 1),
        (2, 1),  # 2 tasks cabem em 1 worker com concorrência 2
        (3, 2),
        (9, 5),
        (15, 5),  # pico de 5 execuções x 3 capturas: limitado ao máximo
        (100, 5),
    ],
)
def test_workers_desejados_respeita_concorrencia_e_limites(demanda, esperado):
    assert workers_desejados(demanda, concorrencia=2, minimo=1, maximo=5) == esperado


def test_workers_desejados_rejeita_configuracao_invalida():
    with pytest.raises(ValueError, match="concorrência"):
        workers_desejados(5, concorrencia=0, minimo=1, maximo=5)
    with pytest.raises(ValueError, match="limites"):
        workers_desejados(5, concorrencia=2, minimo=6, maximo=5)


def test_aumenta_na_hora():
    e = Estabilizador(janela_s=60)
    decisao = e.decidir(agora=0, atuais=1, desejado=5)
    assert (decisao.acao, decisao.alvo) == ("aumentar", 5)


def test_nao_reduz_antes_da_janela():
    e = Estabilizador(janela_s=60)
    e.decidir(agora=0, atuais=5, desejado=5)
    for t in range(10, 60, 10):
        assert e.decidir(agora=t, atuais=5, desejado=1).acao == "manter"


def test_reduz_depois_de_uma_janela_inteira_de_demanda_baixa():
    e = Estabilizador(janela_s=60)
    e.decidir(agora=0, atuais=5, desejado=5)
    decisoes = [e.decidir(agora=t, atuais=5, desejado=1) for t in range(10, 130, 10)]
    reduziu = [d for d in decisoes if d.acao == "diminuir"]
    assert reduziu
    assert reduziu[0].alvo == 1


def test_reduz_para_o_maior_valor_da_janela():
    """Fila oscilando entre 1 e 3 workers: reduz para 3, não para 1."""
    e = Estabilizador(janela_s=60)
    decisoes = [e.decidir(agora=t, atuais=5, desejado=3 if i % 2 else 1) for i, t in enumerate(range(0, 130, 10))]
    reducao = next(d for d in decisoes if d.acao == "diminuir")
    assert reducao.alvo == 3


def test_pico_no_meio_da_janela_cancela_a_reducao():
    e = Estabilizador(janela_s=60)
    for t in range(0, 50, 10):
        e.decidir(agora=t, atuais=5, desejado=1)
    e.decidir(agora=50, atuais=5, desejado=5)  # demanda voltou
    assert e.decidir(agora=60, atuais=5, desejado=1).acao == "manter"


def test_reduz_com_intervalo_irregular_entre_rodadas():
    """Regressão: com rodadas a cada ~10,2 s (e não 10 s exatos) a redução nunca acontecia."""
    e = Estabilizador(janela_s=60)
    e.decidir(agora=0, atuais=5, desejado=5)
    acoes = [e.decidir(agora=10.17 * i, atuais=5, desejado=1).acao for i in range(1, 12)]
    assert "diminuir" in acoes
    assert acoes.index("diminuir") <= 7  # ~61 s depois de a demanda cair


def test_demanda_igual_a_capacidade_zera_a_contagem():
    e = Estabilizador(janela_s=60)
    for t in range(0, 50, 10):
        e.decidir(agora=t, atuais=3, desejado=1)
    e.decidir(agora=50, atuais=3, desejado=3)
    assert e.decidir(agora=60, atuais=3, desejado=1).acao == "manter"
