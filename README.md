# Calango Investimentos · Airflow distribuído com escala automática

Atividade 02 · Orquestração de Workflows.

Pipeline no Apache Airflow que captura **usuários**, **produtos** e **carrinhos (vendas)** da API
do marketplace ([FakeStore API](https://fakestoreapi.com/docs)) **em paralelo** e grava os dados no
banco `calango_dw` (PostgreSQL). O MVP gravava as camadas em arquivos; agora os dados ficam nessa
nova estrutura. O Airflow roda **distribuído** com o **CeleryExecutor**: workers fixos, workers
dinâmicos (`--scale`) e um **autoscaler** que acompanha a demanda entre **1 e 5 workers** sem
interromper tasks em execução.

> Evidências (saídas de terminal e prints das UIs) estão na seção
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

Executado em 26/11/2026 num MacBook (Docker Desktop 24.0.5, Compose v2.20, 8 GB e 5 CPUs para o Docker).
As saídas completas estão em [evidencias/](evidencias/) e os prints em [evidencias/img/](evidencias/img/).

### 1. Carregamento dos serviços: Máquina 1

```bash
cd airflow-scheduler
docker compose -f docker-compose-scheduler.yaml up -d
docker compose -f docker-compose-scheduler.yaml ps -a
```

```
NAME                                      STATUS
calango-scheduler-airflow-flower-1        Up About a minute (healthy)
calango-scheduler-airflow-init-1          Exited (0) About a minute ago
calango-scheduler-airflow-scheduler-1     Up About a minute (healthy)
calango-scheduler-airflow-triggerer-1     Up About a minute (healthy)
calango-scheduler-airflow-webserver-1     Up About a minute (healthy)
calango-scheduler-postgres-1              Up 2 minutes (healthy)
calango-scheduler-postgres_dw-1           Up 2 minutes (healthy)
calango-scheduler-redis-1                 Up 2 minutes (healthy)
calango-scheduler-redis-commander-1       Up 2 minutes (healthy)
```

O `airflow-init` termina com `Exited (0)` (migrou o banco, criou o usuário e a connection
`postgres_dw`). Saídas: [01_maquina1_up.txt](evidencias/01_maquina1_up.txt), [02_maquina1_ps.txt](evidencias/02_maquina1_ps.txt).

![DAG na lista do Airflow](evidencias/img/01_airflow_dags.png)

### 2. Carregamento dos serviços: Máquina 2 com 3 workers fixos

```bash
cd airflow-workers
docker compose -f docker-compose-workers.yaml up -d
docker compose -f docker-compose-workers.yaml ps
```

```
NAME                STATUS
calango-worker-1    Up 50 seconds (healthy)
calango-worker-2    Up 50 seconds (healthy)
calango-worker-3    Up 50 seconds (healthy)
```

**Flower com os 3 workers ativos:**

![Flower com 3 workers](evidencias/img/03_flower_3_workers.png)

**Graph da execução**: as 3 capturas rodam em paralelo e alimentam `conferir_carga`:

![Graph com workers fixos](evidencias/img/02_graph_workers_fixos.png)

O log da task mostra o worker que a executou, a chamada à API, os 20 s de processamento e o XCom pequeno:

![Log de capturar_usuarios](evidencias/img/04_log_task_worker.png)

No banco, as 3 capturas de cada execução **começaram no mesmo segundo, em workers diferentes**, e
nenhuma senha foi gravada ([05_banco_workers_fixos.txt](evidencias/05_banco_workers_fixos.txt)):

```
                run_id                | entidade  | qtd_registros |  worker  |  inicio  |   fim
--------------------------------------+-----------+---------------+----------+----------+----------
 pico_20261126T190328_1               | carrinhos |             7 | worker-3 | 19:03:31 | 19:03:52
 pico_20261126T190328_1               | produtos  |            20 | worker-3 | 19:03:31 | 19:03:52
 pico_20261126T190328_1               | usuarios  |            10 | worker-1 | 19:03:31 | 19:03:52
 scheduled__2026-11-26T21:00:00+00:00 | carrinhos |             7 | worker-2 | 19:03:31 | 19:03:52
 scheduled__2026-11-26T21:00:00+00:00 | produtos  |            20 | worker-2 | 19:03:31 | 19:03:52
 scheduled__2026-11-26T21:00:00+00:00 | usuarios  |            10 | worker-1 | 19:03:31 | 19:03:52

 usuarios_com_senha_gravada
----------------------------
                          0
```

### 3. Interromper e destruir os workers

```bash
docker compose -f docker-compose-workers.yaml down
```

```
 Container calango-worker-1  Stopping
 Container calango-worker-2  Stopping
 Container calango-worker-3  Stopping
 Container calango-worker-2  Stopped
 Container calango-worker-2  Removing
 Container calango-worker-3  Stopped
 Container calango-worker-3  Removing
 Container calango-worker-1  Stopped
 Container calango-worker-1  Removing
 Container calango-worker-1  Removed
 Container calango-worker-2  Removed
 Container calango-worker-3  Removed

$ docker ps --filter name=calango-worker
CONTAINER ID   IMAGE     COMMAND   CREATED   STATUS    PORTS     NAMES
```

Saída completa: [06_workers_fixos_down.txt](evidencias/06_workers_fixos_down.txt).

### 4. Workers dinâmicos: subir com 5

O [docker-compose-workers-dynamic.yaml](airflow-workers/docker-compose-workers-dynamic.yaml) tem um
único serviço `airflow-worker` (sem `container_name`/`hostname` fixos); a quantidade vem do `--scale`.

```bash
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5
docker compose -f docker-compose-workers-dynamic.yaml ps
```

```
NAME                               STATUS
calango-workers-airflow-worker-1   Up 47 seconds (healthy)
calango-workers-airflow-worker-2   Up 46 seconds (healthy)
calango-workers-airflow-worker-3   Up 47 seconds (healthy)
calango-workers-airflow-worker-4   Up 46 seconds (healthy)
calango-workers-airflow-worker-5   Up 45 seconds (healthy)
```

Saídas: [07_dinamico_up_5.txt](evidencias/07_dinamico_up_5.txt), [08_dinamico_ps_5.txt](evidencias/08_dinamico_ps_5.txt).

### 5. Sem derrubar os serviços, reduzir para 2

Para mostrar que a redução **não derruba nada**, ela foi feita **com tasks em execução**: 3 execuções
(9 capturas de 30 s) foram disparadas às 19:06:30 e a redução às 19:06:50.

```bash
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=2
```

```
# 19:06:50 com tasks em execução nos 5 workers:
 Container calango-workers-airflow-worker-1  Running
 Container calango-workers-airflow-worker-3  Running
# 19:07:23 comando terminou (esperou as tasks dos workers removidos)

NAME                               STATUS
calango-workers-airflow-worker-1   Up About a minute (healthy)
calango-workers-airflow-worker-3   Up About a minute (healthy)
```

O Compose manteve 2 workers rodando (Máquina 1 e esses workers não foram reiniciados) e esperou 33 s
até os 3 removidos terminarem suas tasks (*warm shutdown*). Resultado no banco de metadados
([11_tasks_reducao_manual.txt](evidencias/11_tasks_reducao_manual.txt)): **12 de 12 tasks em `success`,
todas na 1ª tentativa**, inclusive as que rodavam nos workers removidos (`dfffa7108096`,
`eaa76a03df5e`, `fb8ece313392`, que terminaram às 19:07:14-15, depois da ordem de redução):

```
         run_id         |      task_id       |  state  | try_number |   hostname   |  inicio  |   fim
------------------------+--------------------+---------+------------+--------------+----------+----------
 pico_20261126T190630_1 | capturar_usuarios  | success |          1 | dfffa7108096 | 19:06:39 | 19:07:15
 pico_20261126T190630_2 | capturar_usuarios  | success |          1 | dfffa7108096 | 19:06:39 | 19:07:14
 pico_20261126T190630_3 | capturar_usuarios  | success |          1 | eaa76a03df5e | 19:06:38 | 19:07:14
 pico_20261126T190630_3 | capturar_produtos  | success |          1 | eaa76a03df5e | 19:06:39 | 19:07:14
 pico_20261126T190630_2 | capturar_carrinhos | success |          1 | fb8ece313392 | 19:06:40 | 19:07:15
 pico_20261126T190630_1 | capturar_produtos  | success |          1 | fb8ece313392 | 19:06:40 | 19:07:15
 ... (as outras 6 nos 2 workers que ficaram: todas success, try_number 1)
```

**Flower** com 5 workers (antes) e com 2 online (depois); os removidos aparecem *Offline*, todos com **Failed = 0**:

![Flower com 5 workers](evidencias/img/05_flower_5_workers.png)

![Flower depois de reduzir para 2](evidencias/img/06_flower_2_workers.png)

### 6. Escala automática: simulação do pico

```bash
docker compose -f docker-compose-workers-dynamic.yaml --profile autoscale up -d --build autoscaler
./scripts/simular_pico.sh 5 20      # 5 execuções AO MESMO TEMPO, 20 s por captura = 15 tasks
./scripts/simular_pico.sh 1 150     # "cauda": 1 execução longa, para a redução acontecer com task rodando
```

O roteiro começou com **1 worker** (o mínimo). [13_pico_disparo.txt](evidencias/13_pico_disparo.txt):

```
19:56:23 disparando 5 execuções simultâneas (20 s por captura, lote pico_20261126T195623)
  pico_20261126T195623_3 -> HTTP 200
  pico_20261126T195623_2 -> HTTP 200
  pico_20261126T195623_1 -> HTTP 200
  pico_20261126T195623_4 -> HTTP 200
  pico_20261126T195623_5 -> HTTP 200
19:56:24 5 execuções criadas = 15 capturas de 20s na fila
```

**Log do autoscaler** ([16_autoscaler_log_pico.txt](evidencias/16_autoscaler_log_pico.txt), linhas repetidas omitidas; data e campo `drenando=0` omitidos para caber):

```
19:56:33 | demanda=15 queued=13 running=2 workers_ativos=1 desejado=5 acao=aumentar | demanda pede 5 workers, há 1
19:56:36 | ESCALA+ 4 worker(s) criado(s): containers do serviço = 5
19:57:28 | demanda=11 queued=1 running=10 workers_ativos=5 desejado=5 acao=manter | capacidade adequada
19:57:51 | demanda=7 queued=6 running=1 workers_ativos=5 desejado=4 acao=manter | demanda abaixo da capacidade há 0s (reduz após 60s)
19:58:52 | demanda=3 queued=0 running=3 workers_ativos=5 desejado=2 acao=diminuir | demanda ficou em até 4 workers por 61s
19:58:54 | ESCALA- worker 425111efa818 drenando: não pega tasks novas, termina as 0 em execução
19:58:59 | ESCALA- worker 425111efa818 removido sem tasks em execução
20:00:10 | demanda=6 queued=0 running=6 workers_ativos=4 desejado=3 acao=diminuir | demanda ficou em até 3 workers por 61s
20:00:12 | ESCALA- worker 3c183912a0a2 drenando: não pega tasks novas, termina as 1 em execução
20:00:32 | demanda=0 queued=0 running=0 workers_ativos=3 drenando=1 desejado=1 acao=manter | ...
20:00:38 | ESCALA- worker 3c183912a0a2 removido sem tasks em execução
20:01:39 | demanda=0 queued=0 running=0 workers_ativos=3 desejado=1 acao=diminuir | demanda ficou em até 1 workers por 67s
20:01:41 | ESCALA- worker fe437b807367 drenando: não pega tasks novas, termina as 0 em execução
20:01:43 | ESCALA- worker cedae4ee2fb1 drenando: não pega tasks novas, termina as 0 em execução
20:01:49 | ESCALA- worker fe437b807367 removido sem tasks em execução
20:01:55 | ESCALA- worker cedae4ee2fb1 removido sem tasks em execução
20:02:05 | demanda=0 queued=0 running=0 workers_ativos=1 desejado=1 acao=manter | capacidade adequada
```

![Demanda e workers ao longo do teste](evidencias/img/14_grafico_escala_automatica.png)

Leitura do gráfico (gerado do log acima com [scripts/grafico_autoscaler.py](scripts/grafico_autoscaler.py)):

- **Aumento**: 10 s depois do disparo a demanda (15 tasks) apareceu e o autoscaler foi **de 1 para 5
  workers** de uma vez. Às 19:57:28 havia **10 tasks rodando ao mesmo tempo** (5 workers × 2).
- **Redução**: em degraus (5 → 4 → 3 → 1), sempre depois de 60 s com a demanda abaixo da capacidade.
  Às 20:00 a execução agendada da hora cheia somou 3 tasks à cauda (`running=6`), e o autoscaler
  manteve 3 workers em vez de cair direto para 2.
- **Sem perda de trabalho**: às 20:00:12 o worker `3c183912a0a2` foi drenado **com 1 task em execução**
  (`capturar_produtos` da cauda, de 150 s). Ela terminou normalmente às 20:00:23 e só às 20:00:38 o
  worker foi removido.

**Pico visto de fora.** No Redis Commander, logo após o disparo (1 worker): `default (13)` tasks
esperando e `unacked_index (2)` em execução:

![Fila no Redis durante o pico](evidencias/img/07_redis_fila_pico.png)

Flower ~40 s depois: **5 workers online, 2 tasks ativas em cada**:

![Flower no pico com 5 workers](evidencias/img/08_flower_pico_5_workers.png)

Flower depois do pico: **1 worker online** (o mínimo); os removidos aparecem *Offline*, todos com **Failed = 0**:

![Flower depois do pico com 1 worker](evidencias/img/10_flower_pos_pico_1_worker.png)

**Nenhuma task com falha.** As 7 execuções do teste (5 do pico, a cauda e a agendada das 20:00)
terminaram em `success`, com **todas as 28 tasks na 1ª tentativa** (`try_number = 1`), ou seja, nada
foi salvo por retry. Veja [17_tasks_escala_automatica.txt](evidencias/17_tasks_escala_automatica.txt):

```
                run_id                | estado_execucao | tasks | sucesso | max_tentativa
--------------------------------------+-----------------+-------+---------+---------------
 pico_20261126T195623_1               | success         |     4 |       4 |             1
 pico_20261126T195623_2               | success         |     4 |       4 |             1
 pico_20261126T195623_3               | success         |     4 |       4 |             1
 pico_20261126T195623_4               | success         |     4 |       4 |             1
 pico_20261126T195623_5               | success         |     4 |       4 |             1
 pico_20261126T195743_1               | success         |     4 |       4 |             1
 scheduled__2026-11-26T22:00:00+00:00 | success         |     4 |       4 |             1

    worker    | tasks | estados | max_tentativa
--------------+-------+---------+---------------
 3c183912a0a2 |     4 | success |             1
 425111efa818 |     3 | success |             1
 571e314421f0 |     7 | success |             1
 cedae4ee2fb1 |     5 | success |             1
 fe437b807367 |     5 | success |             1
```

**Graph sem tasks com falha**: uma execução do pico e a cauda (a que atravessou a drenagem):

![Graph de uma execução do pico](evidencias/img/11_graph_pico_sem_falhas.png)

![Graph da execução longa](evidencias/img/12_graph_cauda_sem_falhas.png)

**Grid**: todas as execuções do dia em verde:

![Grid final](evidencias/img/13_grid_final.png)

**Recursos acompanham a demanda** ([15_recursos_pico.txt](evidencias/15_recursos_pico.txt), soma do `docker stats`):

```
hora     workers  mem_total_MiB  cpu_total_%
19:56:11       1           2720           66
19:57:24       5           5354          218
19:58:58       5           4210           37
19:59:20       4           4211           37
20:00:52       3           3515           11
20:02:03       1           2601           23
```

### Ajustes feitos a partir dos testes

Registro do que deu errado no caminho e como foi resolvido:

1. **Docker Desktop travou no primeiro teste de pico.** Às 19:12, com 5 workers e 10 tasks
   rodando, a VM do Docker (8 GB, 5 CPUs, compartilhados com o resto da stack) saturou: comandos
   `docker` e o DNS interno pararam de responder e foi preciso reiniciar o Docker Desktop. As 15
   capturas já tinham terminado; as 4 tasks `conferir_carga` que ficaram órfãs foram detectadas pelo
   scheduler e **concluídas pelo retry automático** (lote `pico_20261126T190912`, `try_number` 2).
   Para reduzir o consumo: webserver com 2 processos gunicorn em vez de 4
   (`AIRFLOW__WEBSERVER__WORKERS`), healthcheck dos workers de 30 s para 60 s e o autoscaler passou a
   fazer um único `docker inspect` por rodada. No teste seguinte, o pico de memória foi 5,3 GB.
2. **Bug na redução.** A primeira versão nunca reduzia: com rodadas a cada ~10,2 s (e não 10 s
   exatos), a janela de 60 s nunca era considerada "coberta". A regra foi reescrita para contar há
   quanto tempo a demanda está **continuamente** abaixo da capacidade, e um teste de regressão com
   intervalos irregulares foi adicionado ([tests/test_politica.py](tests/test_politica.py)).
3. **`up` sem `--scale` volta o serviço para 1 réplica.** Subir o autoscaler com
   `docker compose ... --profile autoscale up -d` (sem nomear o serviço) recriou o `airflow-worker`
   com 1 réplica. Por isso o comando documentado sobe **só** o serviço: `... up -d --build autoscaler`.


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
└── gerar_pdf.py                       # README -> relatorio/relatorio_atividade_02.pdf
tests/                                 # pytest: política de escala e transformações
evidencias/                            # saídas de terminal (.txt) e prints (img/)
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
