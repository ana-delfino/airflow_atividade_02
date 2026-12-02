-- =============================================================================
-- Banco da Calango (calango_dw): nova estrutura de armazenamento do marketplace.
-- Executado pelo Postgres só na PRIMEIRA inicialização do volume.
--
-- Cada execução da DAG (run_id) grava uma foto completa de cada entidade.
-- Reprocessar a mesma execução substitui as linhas dela (idempotente).
-- =============================================================================

CREATE TABLE IF NOT EXISTS usuarios (
    run_id        TEXT        NOT NULL,
    user_id       INTEGER     NOT NULL,
    username      TEXT,
    email         TEXT,
    nome          TEXT,
    cidade        TEXT,
    payload       JSONB       NOT NULL,
    coletado_em   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, user_id)
);
COMMENT ON TABLE usuarios IS 'Usuários do marketplace (GET /users), uma foto por execução da DAG';

CREATE TABLE IF NOT EXISTS produtos (
    run_id        TEXT          NOT NULL,
    product_id    INTEGER       NOT NULL,
    titulo        TEXT,
    categoria     TEXT,
    preco         NUMERIC(12,2),
    payload       JSONB         NOT NULL,
    coletado_em   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, product_id)
);
COMMENT ON TABLE produtos IS 'Produtos do marketplace (GET /products), uma foto por execução da DAG';

CREATE TABLE IF NOT EXISTS carrinhos (
    run_id        TEXT        NOT NULL,
    cart_id       INTEGER     NOT NULL,
    user_id       INTEGER,
    data_venda    TIMESTAMPTZ,
    qtd_itens     INTEGER,
    payload       JSONB       NOT NULL,
    coletado_em   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, cart_id)
);
COMMENT ON TABLE carrinhos IS 'Carrinhos/vendas (GET /carts), uma foto por execução da DAG';

CREATE TABLE IF NOT EXISTS carrinho_itens (
    run_id        TEXT    NOT NULL,
    cart_id       INTEGER NOT NULL,
    product_id    INTEGER NOT NULL,
    quantidade    INTEGER NOT NULL,
    PRIMARY KEY (run_id, cart_id, product_id)
);
COMMENT ON TABLE carrinho_itens IS 'Itens de cada carrinho (produto x quantidade)';

-- Controle operacional: qual worker capturou cada entidade em cada execução.
CREATE TABLE IF NOT EXISTS controle_coletas (
    run_id        TEXT        NOT NULL,
    entidade      TEXT        NOT NULL,
    qtd_registros INTEGER     NOT NULL,
    worker        TEXT        NOT NULL,
    inicio        TIMESTAMPTZ NOT NULL,
    fim           TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (run_id, entidade)
);
COMMENT ON TABLE controle_coletas IS 'Uma linha por entidade capturada por execução: volume, worker e duração';
