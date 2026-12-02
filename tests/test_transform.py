from decimal import Decimal

from calango import transform

USUARIO = {
    "id": 1,
    "email": "john@gmail.com",
    "username": "johnd",
    "password": "m38rmF$",
    "name": {"firstname": "john", "lastname": "doe"},
    "address": {"city": "kilcoole"},
}


def test_usuario_nao_grava_senha():
    (linha,) = transform.linhas_usuarios([USUARIO])
    user_id, username, email, nome, cidade, payload = linha
    assert (user_id, username, email, nome, cidade) == (1, "johnd", "john@gmail.com", "john doe", "kilcoole")
    assert "password" not in payload
    assert "password" in USUARIO  # não altera o dado original


def test_usuario_sem_nome_e_endereco():
    (linha,) = transform.linhas_usuarios([{"id": 2}])
    assert linha[3] is None and linha[4] is None


def test_produto_arredonda_preco_meio_para_cima():
    (linha,) = transform.linhas_produtos([{"id": 1, "title": "x", "category": "c", "price": 2.675}])
    assert linha[3] == Decimal("2.68")


def test_produto_sem_preco():
    (linha,) = transform.linhas_produtos([{"id": 1}])
    assert linha[3] is None


def test_carrinho_soma_produto_repetido_e_separa_itens():
    carrinho = {
        "id": 7,
        "userId": 3,
        "date": "2020-03-02T00:00:00.000Z",
        "products": [
            {"productId": 1, "quantity": 4},
            {"productId": 2, "quantity": 1},
            {"productId": 1, "quantity": 2},
        ],
    }
    carrinhos, itens = transform.linhas_carrinhos([carrinho])
    assert carrinhos[0][:4] == (7, 3, "2020-03-02T00:00:00.000Z", 7)
    assert sorted(itens) == [(7, 1, 6), (7, 2, 1)]


def test_carrinho_vazio():
    carrinhos, itens = transform.linhas_carrinhos([{"id": 1, "userId": 1, "products": []}])
    assert carrinhos[0][3] == 0
    assert itens == []
