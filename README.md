# Calango Investimentos · Airflow distribuído com escala automática

Atividade 02 · Orquestração de Workflows.

Pipeline no Apache Airflow que captura **usuários**, **produtos** e **carrinhos (vendas)** da API
do marketplace ([FakeStore API](https://fakestoreapi.com/docs)) **em paralelo** e grava os dados no
banco `calango_dw` (PostgreSQL). O MVP gravava as camadas em arquivos; agora os dados ficam nessa
nova estrutura. O Airflow roda **distribuído** com o **CeleryExecutor**: workers fixos, workers
dinâmicos (`--scale`) e um **autoscaler** que acompanha a demanda entre **1 e 5 workers** sem
interromper tasks em execução.

> Evidências (prints do terminal e das interfaces, com as saídas completas em texto) estão na seção
> [Execução e evidências](#execução-e-evidências) e na pasta [evidencias/](evidencias/).
> O relatório em PDF é gerado a partir deste README: [relatorio/relatorio_atividade_02.pdf](relatorio/relatorio_atividade_02.pdf).

## Sumário

- [TL;DR](#tldr)
- [Arquitetura](#arquitetura)
- [Pipeline (DAG)](#pipeline-dag)
- [Banco de dados `calango_dw`](#banco-de-dados-calango_dw)
- [Escala automática: a abordagem](#escala-automática-a-abordagem)
- [Execução e evidências](#execução-e-evidências)
- [Estrutura do projeto](#estrutura-do-projeto)
- [Testes, lint e PDF](#testes-lint-e-pdf)

## TL;DR

```bash
# Máquina 1: banco, fila, scheduler, webserver, Flower
cd airflow-scheduler
cp .env.example .env
docker compose -f docker-compose-scheduler.yaml up -d

# Máquina 2: workers com escala automática (1 a 5)
cd ../airflow-workers
cp .env.example .env
docker compose -f docker-compose-workers-dynamic.yaml --profile autoscale up -d --build autoscaler
docker compose -f docker-compose-workers-dynamic.yaml logs -f autoscaler

# Simular o pico: 5 execuções simultâneas, 20 s de processamento por captura
cd .. && ./scripts/simular_pico.sh 5 20
```

| Interface | Endereço | Login |
|---|---|---|
| Airflow | http://localhost:8088 | `admin` / `admin` |
| Flower (workers) | http://localhost:5556 | - |
| Redis Commander (fila) | http://localhost:8082 | - |
| Banco `calango_dw` | `localhost:5455` | `calango` / `senha_dw_local` |

> As portas foram escolhidas para não colidir com o ambiente do laboratório (8080, 5555, 8081,
> 5432, 6379). Todas podem ser trocadas no `.env`.

## Arquitetura

Em produção, as duas partes ficam em máquinas diferentes. Aqui, as duas "máquinas" são dois
projetos Docker Compose no mesmo computador, ligados pela rede `calango-airflow-net`.

```mermaid
flowchart LR
    nav(["Navegador"])
    api(["FakeStore API"])

    subgraph m1["MÁQUINA 1 · airflow-scheduler"]
        direction TB
        web["webserver :8088<br/>flower :5556<br/>redis-commander :8082"]
        sch["scheduler"]
        redis[("redis<br/>fila default")]
        meta[("postgres<br/>metadados")]
        dw[("postgres_dw<br/>calango_dw")]
    end

    subgraph m2["MÁQUINA 2 · airflow-workers"]
        direction TB
        auto["autoscaler<br/>mede a demanda e<br/>ajusta a quantidade"]
        ws["workers Celery<br/>1 a 5 réplicas<br/>2 tasks cada"]
    end

    nav --> web
    web --> meta
    sch -- "1. publica a task" --> redis
    redis -- "2. worker livre pega" --> ws
    ws -- "3. estado e XCom" --> meta
    ws -- "4. grava os dados" --> dw
    ws -. "GET" .-> api
    auto -- "lê queued + running" --> meta
    auto -- "--scale / drena / remove" --> ws
```

| Arquivo | O que sobe |
|---|---|
| [airflow-scheduler/docker-compose-scheduler.yaml](airflow-scheduler/docker-compose-scheduler.yaml) | Máquina 1: `postgres` (metadados), `postgres_dw` (dados da Calango), `redis` (fila), `redis-commander`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `airflow-triggerer`, `airflow-flower` |
| [airflow-workers/docker-compose-workers.yaml](airflow-workers/docker-compose-workers.yaml) | Máquina 2, versão **fixa**: 3 workers (`worker-1`, `worker-2`, `worker-3`) |
| [airflow-workers/docker-compose-workers-dynamic.yaml](airflow-workers/docker-compose-workers-dynamic.yaml) | Máquina 2, versão **dinâmica**: um serviço `airflow-worker` replicado com `--scale` + o serviço `autoscaler` (profile `autoscale`) |
| [airflow-workers/autoscaler/](airflow-workers/autoscaler/) | Código do autoscaler (`politica.py` = regras puras; `autoscaler.py` = laço que mede e aplica) |

Decisões de infraestrutura:

- **Mesmo Airflow em todos os nós**: imagem `apache/airflow:2.10.5-python3.11`, mesmas
  `FERNET_KEY` e `SECRET_KEY` nos dois `.env` (sem a secret key igual, a UI dá 403 ao abrir o log
  de uma task em execução, que é buscado direto no worker na porta 8793).
- **Pastas compartilhadas**: `dags/`, `plugins/` e `logs/` da Máquina 1 são montadas nos workers
  (em produção seria um compartilhamento de rede, como NFS). DAGs e plugins vão como somente leitura.
- **Dois bancos**: metadados do Airflow e dados da Calango têm ciclos de vida diferentes;
  recriar o Airflow não afeta os dados de negócio.
- **Concorrência de 2 tasks por worker** (`WORKER_CONCURRENCY`): 1 worker = 2 vagas, 5 workers =
  10 vagas. É esse número que o autoscaler usa na conta.
- **Workers em outra máquina**: basta trocar `META_DB_HOST`/`REDIS_HOST` no `.env` da Máquina 2
  pelo IP da Máquina 1 e usar as portas publicadas (`5434` e `6380`).

## Pipeline (DAG)

[airflow-scheduler/dags/calango_captura_dag.py](airflow-scheduler/dags/calango_captura_dag.py), DAG `calango_captura_marketplace`:

```mermaid
flowchart LR
    u["capturar_usuarios<br/>GET /users"] --> c["conferir_carga<br/>confere banco x XCom"]
    p["capturar_produtos<br/>GET /products"] --> c
    k["capturar_carrinhos<br/>GET /carts"] --> c
```

| Requisito | Como foi atendido |
|---|---|
| Capturar Users, Products e Carts | Uma task por entidade (`capturar_usuarios`, `capturar_produtos`, `capturar_carrinhos`) criada a partir da mesma função `@task` com `.override(task_id=...)` |
| Paralelizar as 3 capturas | Não há dependência entre elas: vão juntas para a fila e cada uma pode cair num worker diferente (comprovado nas evidências) |
| TaskFlow API, dependências pela chamada | `@dag` / `@task`; `conferir_carga(resumos)` recebe a lista de retornos das capturas, sem `>>` |
| XCom automático e pequeno | Cada captura retorna só `{entidade, qtd, worker, duracao_s}`; os dados vão direto para o banco |
| Timezone com pendulum | `start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo")`, `catchup=False`, agendamento `0 * * * *` (de hora em hora) |
| Simular processamento | Parâmetro `tempo_processamento_s` (padrão **20 s**) com `time.sleep` em cada captura |
| Pico com várias execuções | `max_active_runs=10` |

Outros cuidados:

- **Retries**: `retries=2` com 30 s de intervalo (API instável). Nas evidências, conferimos
  `try_number = 1` para garantir que nenhuma task precisou de retry por causa da escala.
- **Erros da API** viram `ApiIndisponivelError` com contexto (URL, status, trecho da resposta).
- **Senha não é gravada**: a FakeStore devolve `password` em texto puro nos usuários; o campo é
  removido antes de gravar ([transform.py](airflow-scheduler/dags/calango/transform.py)).
- **Idempotência**: cada captura apaga e regrava as linhas da sua execução (`run_id`) numa única
  transação; reprocessar a execução não duplica dados.

## Banco de dados `calango_dw`

Tabelas criadas por [sql/init_dw.sql](airflow-scheduler/sql/init_dw.sql) na primeira subida do volume:

| Tabela | Conteúdo | Chave |
|---|---|---|
| `usuarios` | GET /users (sem senha): username, email, nome, cidade + payload JSONB | `(run_id, user_id)` |
| `produtos` | GET /products: título, categoria, preço (NUMERIC) + payload | `(run_id, product_id)` |
| `carrinhos` | GET /carts: usuário, data da venda, quantidade de itens + payload | `(run_id, cart_id)` |
| `carrinho_itens` | Produto × quantidade de cada carrinho | `(run_id, cart_id, product_id)` |
| `controle_coletas` | Uma linha por entidade por execução: quantos registros, **qual worker** capturou, início e fim | `(run_id, entidade)` |

```bash
docker compose -f airflow-scheduler/docker-compose-scheduler.yaml exec postgres_dw \
  psql -U calango -d calango_dw -c "select * from controle_coletas order by inicio desc limit 10;"
```

## Escala automática: a abordagem

**Problema** (Black Friday): com 2 workers fixos a fila passou de 1 hora; 5 workers fixos resolvem o pico,
mas ficam ociosos o resto do dia. A diretoria quer que a capacidade **acompanhe a demanda**, entre
**1 e 5 workers**, sem intervenção manual e **sem perder trabalho**.

**Solução**: um serviço `autoscaler` na Máquina 2 ([autoscaler.py](airflow-workers/autoscaler/autoscaler.py))
que, a cada 10 s, mede a demanda, decide quantos workers são necessários e aplica a decisão com o
mesmo `docker compose --scale` que faríamos à mão.

### Em que informação se baseia

Na **demanda de tasks registrada no banco de metadados do Airflow**:

```sql
SELECT count(*) FILTER (WHERE state = 'queued'), count(*) FILTER (WHERE state = 'running')
FROM task_instance WHERE state IN ('queued', 'running');
```

```
workers desejados = ceil((queued + running) / concorrência por worker)     limitado a [1, 5]
```

É a mesma fórmula que o **chart oficial do Airflow usa com o KEDA** no Kubernetes. Ela mede *trabalho
pendente*, não sintoma: `queued` é o que espera vaga e `running` é o que ocupa vaga agora. Com
concorrência 2, 15 tasks pedem 8 workers, limitados a 5. Também mede corretamente o caso em que a fila
do Redis está vazia porque cada worker já pegou o máximo de tasks que consegue rodar.

### Quando aumenta e quando diminui

| | Regra ([politica.py](airflow-workers/autoscaler/politica.py)) | Por quê |
|---|---|---|
| **Aumenta** | Assim que `desejados > ativos`, cria os que faltam de uma vez (`up -d --no-recreate --scale`). Antes de criar, reaproveita um worker que esteja sendo drenado (`add_consumer`) | O pico não pode esperar; criar 4 de uma vez é tão rápido quanto criar 1 (~30 s para o worker ficar pronto) |
| **Diminui** | Só depois que a demanda fica **abaixo da capacidade por 60 s seguidos**, e para o **maior** valor pedido nesse período | Entre uma rodada de tasks e a próxima a fila oscila; sem a janela de estabilização os workers subiriam e desceriam sem parar (a mesma ideia da *stabilization window* do HPA do Kubernetes) |
| **Limites** | `AUTOSCALER_MIN_WORKERS=1`, `AUTOSCALER_MAX_WORKERS=5` (`.env`) | Limite da diretoria: nunca fica sem worker, nunca passa do custo aprovado |

### Como reduz sem perder trabalho

O laboratório (Passo 8) mostrou o problema: remover um worker com `--scale` no meio de uma task faz
a task falhar com `Task received SIGTERM signal`. Duas proteções, uma por cima da outra:

1. **Drenagem pelo autoscaler.** Escolhe primeiro os workers **ociosos** e manda o escolhido parar de
   consumir a fila (`celery control cancel_consumer default`). As tasks que ele já está rodando
   continuam; quando ele fica sem nenhuma task ativa (conferido no Celery e no banco), o autoscaler
   faz `docker stop` + `docker rm`. Se a demanda voltar enquanto ele drena, ele é reaproveitado.
2. **Desligamento gracioso no container** (vale também para a redução manual). A imagem do Airflow
   repassa o SIGTERM a todos os processos do container, inclusive às tasks. Com
   `DUMB_INIT_SETSID=0`, o sinal vai só para o Celery, que faz o *warm shutdown*: para de pegar
   tasks e espera as que estão rodando terminarem. `stop_grace_period: 20m` dá tempo para isso antes
   de o Docker forçar.

### Alternativas consideradas

| Alternativa | Por que não foi a escolhida |
|---|---|
| **5 workers fixos** | Resolve o pico, mas é exatamente o custo ocioso que a diretoria quer evitar |
| **Escala por horário** (cron às 20h sobe 5, às 23h desce para 1) | Simples, mas só cobre o pico previsto; outra promoção ou um atraso fica de fora. Pode complementar a solução como "mínimo maior" na Black Friday |
| **`celery worker --autoscale=10,2`** | Ajusta *processos dentro de um worker*, não máquinas/containers: não reduz custo de infraestrutura nem distribui carga entre máquinas |
| **Escala por CPU/memória** (Docker Swarm, ECS, HPA padrão) | As capturas passam a maior parte do tempo esperando (API, banco, `sleep`): a CPU fica baixa com a fila cheia. A métrica certa é fila de tasks |
| **Tamanho da fila no Redis** (`LLEN default`) | Não enxerga as tasks já em execução nem as reservadas pelos workers; com a fila vazia e todos ocupados, reduziria no meio do trabalho |
| **KEDA no Kubernetes** (chart oficial do Airflow) | É a solução de produção recomendada, com a mesma métrica usada aqui. Exige migrar a infraestrutura para Kubernetes; o autoscaler deste projeto reproduz a lógica no Docker Compose usado na disciplina e facilita essa migração depois |

### Limitações conhecidas

- O autoscaler precisa do `docker.sock` do host (poder de administrador sobre o Docker da Máquina 2).
  Em produção, a decisão iria para o orquestrador (KEDA/HPA ou o autoscaling do provedor de nuvem).
- Um worker novo leva ~30 s para ficar pronto; um pico menor que isso é absorvido pela fila.
- O Flower mantém os workers removidos na lista como *Offline* (às vezes com o contador *Active*
  congelado); o estado real das tasks está no Airflow e no banco.

## Execução e evidências

Roteiro executado do zero em **03/12/2026, das 08:52 às 09:26**, num MacBook (Docker Desktop 24.0.5,
Compose v2.20, 8 GB e 5 CPUs para o Docker). Antes de começar, os dois ambientes foram derrubados com
os volumes (`down -v`), então os bancos foram criados vazios.

**Como ler os prints do terminal.** Todos são capturas da janela real do Terminal do macOS, com os
comandos rodando na hora. O prompt mostra **data e hora** (`03/12/2026 08:52:54`); a partir do passo 5,
cada comando também imprime `# comando iniciado às HH:MM:SS`. A saída completa de cada print está em
texto na pasta [evidencias/](evidencias/), com o mesmo número. As consultas SQL usadas estão em
[scripts/sql/](scripts/sql/), para quem quiser rodar de novo.

### 1. Carregamento dos serviços: Máquina 1

Banco de metadados, banco `calango_dw`, Redis, Redis Commander, `airflow-init`, scheduler, triggerer,
webserver e Flower, subindo na ordem das dependências (`grep -v Waiting` só tira as linhas de espera
para caber na tela):

![Máquina 1: docker compose up](evidencias/img/term_01_maquina1_up.png)

Um minuto depois, todos `healthy`. O `airflow-init` termina com `Exited (0)`: ele migrou o banco,
criou o usuário `admin` e a connection `postgres_dw`.

![Máquina 1: docker compose ps](evidencias/img/term_02_maquina1_ps.png)

A DAG aparece no Airflow, ainda pausada:

![DAG na lista do Airflow](evidencias/img/01_airflow_dags.png)

### 2. Carregamento dos serviços: Máquina 2 com 3 workers fixos

O [docker-compose-workers.yaml](airflow-workers/docker-compose-workers.yaml) declara 3 serviços
(`airflow-worker-1..3`) com `hostname` fixo `worker-N`, entrando na rede da Máquina 1:

![3 workers fixos: up](evidencias/img/term_03_workers_fixos_up.png)

![3 workers fixos: ps](evidencias/img/term_04_workers_fixos_ps.png)

Uma execução disparada pela API REST (o script também despausa a DAG, o que cria a execução agendada
da hora):

![Disparo de uma execução](evidencias/img/term_05_disparo_workers_fixos.png)

**Flower com os 3 workers ativos**, cada um rodando 2 tasks (as 6 capturas das 2 execuções):

![Flower com 3 workers](evidencias/img/03_flower_3_workers.png)

**Graph da execução**: as 3 capturas rodam em paralelo e alimentam `conferir_carga`:

![Graph com workers fixos](evidencias/img/02_graph_workers_fixos.png)

O log da task mostra o worker que a executou (`worker-3`), a chamada à API, os 20 s de processamento
e o XCom pequeno que ela devolve:

![Log de capturar_usuarios](evidencias/img/04_log_task_worker.png)

O mesmo resumo aparece na aba **XCom** de cada captura. Para os carrinhos, `qtd = 7`, o mesmo número
gravado no banco:

![XCom de capturar_carrinhos](evidencias/img/04b_xcom_carrinhos.png)

No banco `calango_dw`, as 6 capturas **começaram no mesmo segundo (08:56:02), em workers diferentes**,
e nenhuma senha foi gravada:

![Banco calango_dw com workers fixos](evidencias/img/term_06_banco_workers_fixos.png)

### 3. Interromper e destruir os workers

`down` para e remove os 3 containers; o `docker ps -a` logo depois não encontra mais nenhum:

![Workers fixos destruídos](evidencias/img/term_07_workers_fixos_down.png)

### 4. Workers dinâmicos: subir com 5

O [docker-compose-workers-dynamic.yaml](airflow-workers/docker-compose-workers-dynamic.yaml) tem um
único serviço `airflow-worker` (sem `container_name`/`hostname` fixos); a quantidade vem do `--scale`:

![5 workers dinâmicos: up](evidencias/img/term_08_dinamico_up_5.png)

![5 workers dinâmicos: ps](evidencias/img/term_09_dinamico_ps_5.png)

No Flower, os 5 novos aparecem *Online* (nome = id do container) e os 3 fixos, já destruídos, *Offline*:

![Flower com 5 workers](evidencias/img/05_flower_5_workers.png)

### 5. Sem derrubar os serviços, reduzir para 2

Para provar que a redução **não derruba nada**, ela foi feita **com tasks rodando**. Num único print:

1. **09:01:51**: 3 execuções disparadas (9 capturas de 30 s);
2. **09:01:57**: a consulta ao banco mostra **9 tasks rodando, espalhadas pelos 5 workers**;
3. **09:02:00**: `--scale airflow-worker=2`. O comando só termina às **09:02:28**: o Compose manteve
   2 workers (sem reiniciar nada da Máquina 1 nem esses 2) e esperou os 3 removidos terminarem suas
   tasks (*warm shutdown*).

![Redução de 5 para 2 com tasks em execução](evidencias/img/term_10_dinamico_reduz_2.png)

Flower no mesmo momento da consulta, com os 5 workers ocupados:

![Flower com 5 workers ocupados](evidencias/img/05b_flower_5_workers_ocupados.png)

Resultado no banco de metadados: **12 de 12 tasks em `success`, todas na 1ª tentativa**
(`try_number = 1`). Inclusive as que rodavam nos workers removidos (`1294bd52370a`, `4119441fe6dd`,
`488a359918f9`), que terminaram às 09:02:24, **depois** da ordem de redução:

![Tasks da redução manual](evidencias/img/term_11_tasks_reducao_manual.png)

Flower depois: **2 workers online**; os removidos ficam na lista como *Offline*, todos com
**Failed = 0**. (O Flower congela o contador *Active* de quem sai; o estado real das tasks é o do
banco, acima.)

![Flower depois de reduzir para 2](evidencias/img/06_flower_2_workers.png)

### 6. Escala automática: simulação do pico

O autoscaler sobe como um serviço a mais da Máquina 2 (perfil `autoscale`). O comando nomeia o
serviço para não mexer na quantidade de workers que já está rodando:

![Autoscaler: up](evidencias/img/term_12_autoscaler_up.png)

> O build levou 12 minutos (09:03 → 09:15) só porque o acesso ao Docker Hub estava lento; todas as
> camadas já estavam em cache (`CACHED`).

Com 2 workers e nenhuma demanda, a primeira decisão dele foi **reduzir para o mínimo, 1 worker**
(09:16:32, depois de 60 s ocioso). A partir daí, o pico:

```bash
./scripts/simular_pico.sh 5 20      # 5 execuções AO MESMO TEMPO, 20 s por captura = 15 tasks
./scripts/simular_pico.sh 1 150     # "cauda": 1 execução longa, para a redução acontecer com task rodando
```

**09:20:27, 1 worker; 09:20:30, 5 execuções simultâneas criadas:**

![Disparo do pico](evidencias/img/term_13_pico_disparo.png)

**Fila no Redis** logo depois, ainda com 1 worker: `default (13)` tasks esperando e
`unacked_index (2)` em execução (1 worker × concorrência 2):

![Fila no Redis durante o pico](evidencias/img/07_redis_fila_pico.png)

**09:20:57, 27 s depois do disparo: 5 workers e 10 tasks rodando ao mesmo tempo** (2 por worker).
Os 4 novos ainda aparecem `health: starting`, mas já estão processando:

![Pico com 5 workers](evidencias/img/term_14_pico_5_workers.png)

Flower no mesmo instante, **5 workers online com 2 tasks ativas em cada**:

![Flower no pico com 5 workers](evidencias/img/08_flower_pico_5_workers.png)

Grid do Airflow logo depois:

![Grid durante o pico](evidencias/img/09_grid_pico.png)

**09:21:19, a cauda**: 1 execução com captura de 150 s:

![Disparo da cauda](evidencias/img/term_15_cauda_disparo.png)

**Log do autoscaler**: só as decisões de escala (o log completo, com uma linha a cada 10 s, está em
[17_autoscaler_log_completo.txt](evidencias/17_autoscaler_log_completo.txt)):

![Log do autoscaler](evidencias/img/term_16_autoscaler_log.png)

Lendo o log (o pico das 09:20 é o descrito acima; sobre o das 09:17, veja o item 4 de
[Ajustes feitos a partir dos testes](#ajustes-feitos-a-partir-dos-testes)):

| Hora | Decisão | Por quê |
|---|---|---|
| 09:16:32 | 2 → 1 | 60 s sem demanda: vai para o mínimo |
| 09:20:36 | **1 → 5** (criados às 09:20:38) | 15 tasks pedem 8 workers; o máximo é 5 |
| 09:22:19 | 5 → 3 | o pico acabou; a cauda (3 tasks) pediu até 3 workers nos últimos 61 s. Saem 2 workers **ociosos** |
| 09:23:41 | 3 → 2 | `5b278953fc70` é drenado **com 1 task em execução** |
| 09:23:58 | remoção | `5b278953fc70` só é removido depois que a task termina |
| 09:24:58 | 2 → 1 | volta ao mínimo |

**Sem perda de trabalho na redução.** A task que estava no worker drenado é a `capturar_carrinhos`
da cauda: rodou das 09:21:20 às 09:23:51 em `5b278953fc70`, terminou em `success` na 1ª tentativa, e
o worker só foi removido às 09:23:58. No fim, sobram o worker mínimo e o autoscaler:

![Cauda atravessando a drenagem](evidencias/img/term_18_cauda_drenagem.png)

![Demanda e workers ao longo do teste](evidencias/img/14_grafico_escala_automatica.png)

O gráfico (gerado do log completo com [scripts/grafico_autoscaler.py](scripts/grafico_autoscaler.py))
mostra os dois picos: a capacidade **sobe junto** com a demanda e **desce em degraus**, sempre 60 s
depois de a demanda cair.

Flower depois do pico: **1 worker online** (o mínimo). Todos os outros, de todos os passos, aparecem
*Offline* e com **Failed = 0**:

![Flower depois do pico com 1 worker](evidencias/img/10_flower_pos_pico_1_worker.png)

**Nenhuma task com falha.** Resumo de **todas as execuções do dia**, direto do banco de metadados:
**20 execuções, 80 tasks, todas em `success` e na 1ª tentativa** (`max_tentativa = 1`), ou seja,
nenhuma foi salva por retry. Elas rodaram em **19 workers diferentes**, entre fixos e dinâmicos:

![Resumo de todas as execuções](evidencias/img/term_19_resumo_execucoes.png)

**Graph sem tasks com falha**: uma execução do pico e a cauda (a que atravessou a drenagem):

![Graph de uma execução do pico](evidencias/img/11_graph_pico_sem_falhas.png)

![Graph da execução longa](evidencias/img/12_graph_cauda_sem_falhas.png)

**Grid**: as 20 execuções do dia em verde ("Total success 20"):

![Grid final](evidencias/img/13_grid_final.png)

**Recursos acompanham a demanda** (soma do `docker stats` de todos os containers a cada ~5 s,
[20_recursos_pico.txt](evidencias/20_recursos_pico.txt)):

```
hora     workers  mem_total_MiB  cpu_total_%
09:16:50       1           2691            6
09:17:23       5           5367          440    <- 1º pico
09:19:13       2           3286           66
09:21:08       5           5542           63    <- 2º pico (maior uso de memória: 5,4 GB)
09:22:31       3           3957           15
09:24:00       2           3217            7
09:25:12       1           2718           13
```

### Ajustes feitos a partir dos testes

Registro do que deu errado no caminho e como foi resolvido.

Durante o desenvolvimento (26/11/2026):

1. **Docker Desktop travou no primeiro teste de pico.** Com 5 workers e 10 tasks rodando, a VM do
   Docker (8 GB, 5 CPUs, compartilhados com o resto da stack) saturou: comandos `docker` e o DNS
   interno pararam de responder e foi preciso reiniciar o Docker Desktop. As tasks órfãs foram
   detectadas pelo scheduler e concluídas pelo retry automático. Para reduzir o consumo: webserver
   com 2 processos gunicorn em vez de 4 (`AIRFLOW__WEBSERVER__WORKERS`), healthcheck dos workers de
   30 s para 60 s e o autoscaler passou a fazer um único `docker inspect` por rodada. Na execução
   final, o pico de memória foi 5,4 GB e nada travou.
2. **Bug na redução.** A primeira versão nunca reduzia: com rodadas a cada ~10,2 s (e não 10 s
   exatos), a janela de 60 s nunca era considerada "coberta". A regra foi reescrita para contar há
   quanto tempo a demanda está **continuamente** abaixo da capacidade, e um teste de regressão com
   intervalos irregulares foi adicionado ([tests/test_politica.py](tests/test_politica.py)).
3. **`up` sem `--scale` volta o serviço para 1 réplica.** Subir o autoscaler com
   `docker compose ... --profile autoscale up -d` (sem nomear o serviço) recriou o `airflow-worker`
   com 1 réplica. Por isso o comando documentado sobe **só** o serviço: `... up -d --build autoscaler`.

Na execução final com prints (03/12/2026), dois passos foram feitos duas vezes, e as duas rodadas
aparecem nos dados (por isso há 20 execuções e 19 workers no resumo):

4. **Pico das 09:17 (`pico_20261203T091705`).** O autoscaler funcionou igual ao das 09:20 (1 → 5 às
   09:17:09, 10 tasks rodando às 09:17:30, depois 5 → 2 → 1), mas os prints da interface saíram
   atrasados: o roteiro esperava os 5 workers ficarem `healthy`, o que leva até 60 s, e o pico
   (~70 s) já tinha acabado. O pico foi repetido às 09:20 esperando só os containers existirem.
5. **Primeira redução 5 → 2 (08:59, `pico_20261203T085920`).** Também terminou com 12/12 tasks em
   `success` na 1ª tentativa, mas o print ficou ambíguo: o prompt mostrava o horário em que apareceu,
   não o do comando, e a redução parecia ter sido feita junto com o disparo. Foi repetida às 09:01
   com o horário de início de cada comando e a consulta das tasks rodando antes da redução.

## Estrutura do projeto

```
airflow-scheduler/                     # MÁQUINA 1
├── docker-compose-scheduler.yaml
├── .env.example
├── sql/init_dw.sql                    # tabelas do calango_dw
└── dags/
    ├── calango_captura_dag.py         # DAG (TaskFlow): só orquestração
    └── calango/                       # ignorado pelo parser (.airflowignore)
        ├── api.py                     # cliente da API
        ├── transform.py               # regras puras (testadas)
        └── db.py                      # gravação no calango_dw (PostgresHook)
airflow-workers/                       # MÁQUINA 2
├── docker-compose-workers.yaml        # 3 workers fixos
├── docker-compose-workers-dynamic.yaml# workers com --scale + autoscaler
├── .env.example
└── autoscaler/
    ├── Dockerfile                     # python + docker CLI/compose
    ├── politica.py                    # regra de decisão (pura, testada)
    └── autoscaler.py                  # laço: mede, decide, aplica
scripts/
├── simular_pico.sh                    # dispara N execuções simultâneas pela API REST
├── sql/                               # consultas usadas nas evidências (banco e metadados)
├── grafico_autoscaler.py              # log do autoscaler -> gráfico demanda x workers
└── gerar_pdf.py                       # README -> relatorio/relatorio_atividade_02.pdf
tests/                                 # pytest: política de escala e transformações
evidencias/                            # prints (img/) e saídas completas de terminal (.txt)
```

## Testes, lint e PDF

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest          # 21 testes: política de escala e transformações (sem Docker, sem rede)
.venv/bin/ruff check .    # padrão de código (pyproject.toml)

# Relatório em PDF (precisa de pandoc, Google Chrome e playwright)
.venv/bin/pip install playwright && .venv/bin/python scripts/gerar_pdf.py
```

### Encerrar o ambiente

Primeiro a Máquina 2 (ela usa a rede da Máquina 1), depois a Máquina 1:

```bash
cd airflow-workers  && docker compose -f docker-compose-workers-dynamic.yaml --profile autoscale down
cd ../airflow-scheduler && docker compose -f docker-compose-scheduler.yaml down      # -v apaga os bancos
```
