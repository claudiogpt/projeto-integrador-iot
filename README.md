# AcmeTech — Plataforma de Dados para IoT Industrial

Projeto Integrador de **Integração de Dados II** · PUC Minas · 1º semestre de 2026
Prof. Ricardo Carlini Sperandio

> **Entrega 3 — Integração final.** Streaming com Kafka KRaft, detector de
> anomalias em janela deslizante, cliente resiliente Open-Meteo, validações de
> qualidade registradas na Gold e documentação final.
>
> As Entregas 1 e 2 continuam valendo e estão documentadas nas seções abaixo.

## Grupo

| Nome | Matrícula | Entrega 1 | Entrega 2 | Entrega 3 |
|---|---|---|---|---|
| Cláudio Augusto | 835748 | infraestrutura, simulador, modelagem NoSQL e ingestão Bronze | jobs Spark Silver/Gold, DAG do Airflow, verificações de qualidade e dashboard | briefing, padrões (`AGENTS.md`) e revisão |
| Henri Ramos | 1485009 | Decisões de Arquitetura, Revisão | Decisões de Arquitetura, Revisão | Kafka/streaming, detector de anomalias, cliente Open-Meteo, validações de qualidade, ADRs, relatório e roteiro de demo |

---

## 1. O que já funciona

```
                       Entrega 1                                     Entrega 2
  ┌───────────┐ JSON Lines ┌──────────┐ Parquet ┌────────┐ Spark ┌────────┐ Spark ┌────────┐
  │ Simulador │───────────▶│ Ingestão │────────▶│ Bronze │──────▶│ Silver │──────▶│  Gold  │
  └───────────┘            └────┬─────┘  dt=    └────────┘   ▲   └────────┘       └───┬────┘
                                │ rejeitados                 │ catálogo                │
                                ▼                     ┌──────┴──────┐           ┌─────▼─────┐
                         quarantine/                  │   MongoDB   │           │ Dashboard │
                                                      │  (catálogo) │           │ Streamlit │
                                                      └─────────────┘           └───────────┘

            Airflow (DAG diário): seed_catalog ┐
                                  simulate ────┴▶ ingest_bronze ▶ bronze_to_silver
                                               ▶ silver_to_gold ▶ quality_checks ▶ cleanup

            Entrega 3: Kafka → streaming, detector de anomalias, alertas, API externa
```

Tudo sobe com um `docker compose up`: object storage (S3), MongoDB, Airflow
(com Spark embutido) e o dashboard. O Airflow roda o fluxo de ponta a ponta
para um dia de operação; o dashboard lê só a Gold.

![Dashboard da Entrega 2](docs/img/dashboard_e2.png)

## 2. Pré-requisitos

- Docker com Compose v2 (`docker compose version`), com **~6 GB de RAM** livres
  para os contêineres (o Spark do Airflow usa até 2 GB)
- Python 3.12 (só para os comandos e testes fora dos contêineres)
- Java 17 ou 21 apenas se for rodar os testes do Spark fora do Docker
- Portas livres: **8333** (API S3), **9333** (status), **27017** (MongoDB),
  **8080** (Airflow), **8501** (dashboard), **9092** (Kafka)

## 3. Executando do zero

```sh
git clone <URL-DO-REPOSITORIO> && cd projeto-integrador
```

```sh
cp .env.example .env
```

Edite o `.env` e troque as senhas. Ele **nunca** é versionado (está no
`.gitignore`); o `.env.example` é o único arquivo de credenciais no Git, e com
valores de exemplo. A `MONGO_URI` referencia `${MONGO_USER}`/`${MONGO_PASSWORD}`,
então basta trocar a senha em um lugar.

> O MongoDB só aplica usuário e senha na **primeira** criação do volume. Se você
> trocar as credenciais depois de já ter subido a plataforma, rode
> `docker compose down -v` antes de subir de novo.

```sh
docker compose up -d --wait
```

Isso sobe o object storage, o MongoDB, cria o bucket do lakehouse e sobe o
Airflow (com o Postgres de metadados) e o dashboard. Na **primeira vez** o
Compose constrói as imagens do Airflow e do dashboard (alguns minutos: baixa
Java, PySpark e os JARs do S3A). O `--wait` só retorna quando os healthchecks
passam. Se faltar alguma variável no `.env`, o Compose falha na hora dizendo
qual é.

> Os passos abaixo (seed, simulador, ingestão manual) são a **Entrega 1**,
> executada à mão. Para a Entrega 2 basta pular para a
> [seção 3.1](#31-entrega-2--pipeline-orquestrado): o DAG faz tudo isso sozinho.

```sh
python3.12 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
```

```sh
python catalog/seed_catalog.py --machines 6 --lines 2 --interval 60
```

```sh
mkdir -p data && python simulator/simulator.py --machines 6 --lines 2 --count 5000 --interval 60 --seed 42 --start 2026-03-01T22:00:00 --anomaly-rate 0.002 --invalid-rate 0.01 --stats > data/readings.jsonl
```

```sh
python ingest/ingest_bronze.py data/readings.jsonl
```

Saída real deste comando (o lote começa às 22:00 UTC e cruza a meia-noite, por
isso duas partições):

```
readings.jsonl (batch cc40df689e53bdf5): 4944 válidas, 56 rejeitadas
  dt=2026-03-01: recebidas   2848  novas   2848  total na partição   2848
  dt=2026-03-02: recebidas   2096  novas   2096  total na partição   2096
  quarentena: 56 registros em s3://lakehouse/quarantine/sensor_readings/batch=cc40df689e53bdf5.jsonl
       10x Additional properties are not allowed ('operator_notes' was
        9x 'unit' is a required property
        8x 'humidity' is not one of ['temperature', 'vibration', 'press
```

Rode o **mesmo comando de ingestão outra vez**: a coluna `novas` zera e o total
não muda. É a idempotência exigida pelo barema.

```
  dt=2026-03-01: recebidas   2848  novas      0  total na partição   2848
  dt=2026-03-02: recebidas   2096  novas      0  total na partição   2096
```

### 3.1 Entrega 2 — pipeline orquestrado

Abra o Airflow em **http://localhost:8080** (ambiente local: entra sem login).
O DAG `acmetech_lakehouse` aparece pausado. Para processar um dia específico:
**Trigger** → preencha `dia` com `2026-03-01` → **Trigger**. Ou pela linha de
comando:

```sh
docker compose exec airflow airflow dags unpause acmetech_lakehouse
```

```sh
docker compose exec airflow airflow dags trigger acmetech_lakehouse -c '{"dia": "2026-03-01"}'
```

Em ~1,5 min a execução fica verde. Saída real das tarefas para esse dia
(6 máquinas × 4 sensores × 1 leitura/min × 24 h = 34.560 leituras):

```
simulate          total: 34560 — normal 95,23% · drift 2,66% · stuck 1,02% · spike 0,13% · inválidas ~1%
ingest_bronze     34226 válidas, 334 rejeitadas → dt=2026-03-01: novas 34226
bronze_to_silver  34226 lidas da bronze → 34226 na silver, 0 reprovadas no catálogo, 0 duplicadas removidas
silver_to_gold    sensor_hourly=576 machine_daily=6 line_hourly=48 line_daily=2 data_quality_daily=1
quality_checks    ok silver tem dados para cada data (1 data(s))
                  ok reading_id único na silver (0 duplicado(s))
                  ok silver enriquecida pelo catálogo (0 sem enriquecimento)
                  ok gold reconcilia com silver (silver=34226 gold=34226)
                  ok machine_daily: 1 linha por máquina/dia (0 repetida(s))
                  ok tabelas por linha reconciliam (line_hourly=34226 silver=34226; line_daily=6 máquinas, machine_daily=6)
                  ok disponibilidade e completude em [0, 1] (0 fora do intervalo)
                  ok taxa de reprovação ≤ 5% (pior dia: 0.00%)
```

Disparar de novo o mesmo dia **não muda nenhuma contagem** (a ingestão
responde `novas 0` e Silver/Gold sobrescrevem só `dt=2026-03-01`).

Com o DAG despausado, o agendamento `@daily` processa sozinho, toda
madrugada, o último dia completo (ontem).

O dashboard fica em **http://localhost:8501**.

### 3.2 Encerrando

`docker compose down` (preserva os dados) ou `docker compose down -v` (apaga
lakehouse, catálogo e o histórico do Airflow).

> Há um `Makefile` com atalhos para todos esses comandos (`make help`). Ele é
> conveniência: nada depende dele.

## 4. Verificando a entrega

```sh
.venv/bin/python -m pytest -q tests
```

32 testes, nenhum precisa de Docker: 22 do simulador e da ingestão, e 10 dos
jobs Spark (Silver, padronização de unidades, Gold por máquina e por linha,
disponibilidade, status de saúde e idempotência), que montam uma Bronze
real em disco com o próprio código da ingestão. Os do Spark exigem
`pip install -r requirements-spark.txt` e Java 17/21; sem PySpark eles são
pulados (`skipped`).

```sh
./scripts/smoke_test.sh
```

Teste ponta a ponta contra a plataforma no ar. Ele verifica, com a saída real:

| # | O que verifica |
|---|---|
| 1 | catálogo populado e consultas usando índice (IXSCAN, não COLLSCAN) |
| 2 | Bronze em Parquet, particionada por data, sem `reading_id` duplicado |
| 3 | reexecutar a mesma entrada **não duplica** nada |
| 4 | um segundo lote do mesmo dia **soma** sem apagar o anterior |
| 5 | registros inválidos vão para a quarentena, nunca para a Bronze |

```sh
./scripts/smoke_test_e2.sh 2026-03-01
```

Teste ponta a ponta da Entrega 2, pelo próprio Airflow:

| # | O que verifica |
|---|---|
| 1 | o DAG carrega sem erro de importação |
| 2 | uma execução para o dia termina com sucesso (incluindo `quality_checks`) |
| 3 | Silver sem `reading_id` duplicado; soma da Gold = linhas da Silver |
| 4 | **reexecutar** o DAG para o mesmo dia não muda nenhuma contagem |
| 5 | o dashboard responde |

Saída real (plataforma recém-criada com `docker compose down -v && docker compose up -d --wait`):

```
== 1. DAG carregado
  ok nenhum erro de importação
== 2. execução para 2026-03-01
  ok DAG terminou com sucesso
== 3. Silver e Gold
  ok silver tem 34226 leituras em dt=2026-03-01
  ok nenhum reading_id duplicado
  ok gold reconcilia com a silver (34226)
  ok machine_daily tem 6 máquinas
== 4. reexecução idempotente
  ok mesmas contagens após reexecutar (34226 / 34226 / 6)
== 5. dashboard
  ok dashboard no ar em http://localhost:8501
```

```sh
.venv/bin/python catalog/example_queries.py
```

Uma consulta por padrão de acesso, com o plano de execução de cada uma.

## 5. Estrutura do repositório

```
projeto-integrador/
├── docker-compose.yml          infraestrutura como código (Entregas 1 e 2)
├── .env.example                modelo de credenciais; o .env fica fora do Git
├── Makefile                    atalhos para os comandos deste README
├── AGENTS.md / CLAUDE.md       contexto e padrões do projeto para assistentes de IA
├── requirements.txt            dependências da Entrega 1
├── requirements-spark.txt      + PySpark e Streamlit, para rodar fora do Docker
├── contracts/
│   ├── sensor_reading.v1.schema.json   contrato original do starter kit
│   └── sensor_reading.v2.schema.json   v2: acrescenta anomaly_type (gabarito)
├── simulator/simulator.py      gerador de leituras sintéticas
├── ingest/ingest_bronze.py     validação, quarentena e escrita Parquet idempotente
├── catalog/
│   ├── seed_catalog.py         cria coleções, validador, índices e popula
│   └── example_queries.py      uma consulta por padrão de acesso, com explain()
├── spark/                                              (Entrega 2)
│   ├── common.py               SparkSession + S3A, caminhos, catálogo achatado
│   └── jobs/
│       ├── bronze_to_silver.py dedupe, conformidade com o catálogo, enriquecimento
│       ├── silver_to_gold.py   sensor_hourly, machine_daily, line_hourly, line_daily, data_quality_daily
│       └── quality_checks.py   reconciliação Silver × Gold; falha o DAG se divergir
├── airflow/                                            (Entrega 2)
│   ├── Dockerfile              Airflow 3.1 + Java 17 + PySpark 4.0 + JARs S3A
│   └── dags/acmetech_lakehouse.py
├── dashboard/                                          (Entrega 2)
│   ├── Dockerfile
│   └── app.py                  Streamlit; lê só a Gold
├── tests/                      testes unitários (sem Docker)
├── scripts/
│   ├── smoke_test.sh           ponta a ponta da Entrega 1
│   └── smoke_test_e2.sh        ponta a ponta da Entrega 2 (via Airflow)
└── docs/
    ├── modelagem_nosql.md      padrões de acesso, modelo, índices, justificativa
    ├── camadas.md              contrato e esquema de cada camada (Bronze/Silver/Gold)
    ├── entrega3_briefing.md    o que falta na Entrega 3, arquitetura sugerida e prompt inicial
    ├── img/                    capturas de tela
    └── adr/                    decisões de arquitetura (ADR-0001 a 0006)
```

## 6. Simulador

```sh
python simulator/simulator.py --help
```

| Opção | Padrão | Efeito |
|---|---|---|
| `--machines` / `--lines` | 6 / 2 | tamanho do parque (`M-001…`, `L-01…`) |
| `--interval` | 1.0 | segundos entre duas leituras do mesmo sensor |
| `--count` | infinito | para após N leituras |
| `--anomaly-rate` | 0.01 | probabilidade de **iniciar** um episódio de anomalia |
| `--invalid-rate` | 0.0 | fração de linhas que **violam** o contrato |
| `--seed` | aleatório | fixa os valores gerados |
| `--start` | agora | primeiro `event_time` (ISO 8601; sem fuso = UTC) |
| `--realtime` | desligado | dorme entre as rodadas (produtor Kafka na Entrega 3) |
| `--stats` | desligado | resumo por tipo de anomalia em stderr |

### Anomalias ≠ registros inválidos

Esta distinção é deliberada, e cada lado exercita um componente diferente:

- **Anomalia** (`--anomaly-rate`): leitura **válida** no contrato, com valor
  anormal. É o alvo do **detector de anomalias** (Entrega 3). Vem marcada com
  `injected_anomaly: true` e `anomaly_type`: o **gabarito**, usado para medir o
  detector, nunca para detectar.
- **Registro inválido** (`--invalid-rate`): linha que **viola** o contrato. É o
  alvo da **validação de qualidade**: a ingestão rejeita e manda para a
  quarentena.

### Tipos de anomalia

Anomalias são **episódios com estado**, não eventos isolados — uma deriva ou um
sensor travado duram várias leituras do mesmo sensor:

| Tipo | Duração | Comportamento |
|---|---|---|
| `spike` | 1–3 leituras | pico abrupto de 4σ a 9σ (ex.: superaquecimento momentâneo) |
| `drift` | 20–60 leituras | rampa linear: o desvio cresce progressivamente até 4σ–9σ |
| `stuck` | 15–40 leituras | sensor travado: repete **exatamente** o mesmo valor |

Por isso `--anomaly-rate` é a probabilidade de **iniciar** um episódio, não a
fração de leituras anômalas. Vale aproximadamente:

```
fração_anômala ≈ (taxa × duração_média) / (1 + taxa × duração_média)
```

Com duração média de ~23 leituras, `--anomaly-rate 0.002` dá ~4% de leituras
anômalas e `0.02` dá ~30%. O `--stats` imprime a fração real de cada execução.

### Tipos de registro inválido

`missing_required` (sem `unit`), `bad_enum` (`sensor_type: "humidity"`),
`bad_pattern` (`machine_id: "MAQ-1"`), `wrong_type` (`value` como string),
`naive_timestamp` (sem fuso), `unknown_field` (viola
`additionalProperties: false`) e `broken_json` (linha truncada).

## 7. Camada Bronze

**Layout** (Hive-style, o que o Spark da Entrega 2 lê sem configuração extra):

```
s3://lakehouse/
├── bronze/sensor_readings/dt=2026-03-01/part-0000.parquet
├── bronze/sensor_readings/dt=2026-03-02/part-0000.parquet
└── quarantine/sensor_readings/batch=cc40df689e53bdf5.jsonl
```

A partição usa a **data UTC do `event_time`**, não a data de ingestão: uma
leitura das 23:30 em UTC−3 cai na partição do dia seguinte, e um reprocessamento
sempre recai na mesma partição.

**Esquema** explícito (sem inferência de tipos), com os campos do contrato mais
três de linhagem: `ingested_at`, `source_file` e `batch_id` — o `batch_id` é o
hash SHA-256 do arquivo de entrada, então o mesmo arquivo sempre gera o mesmo id.

**Idempotência** por ler → mesclar → deduplicar por `reading_id` → sobrescrever.
Sobrescrever a partição sem mesclar seria idempotente para o mesmo arquivo, mas
apagaria os lotes anteriores do mesmo dia; o raciocínio completo está no
[ADR-0003](docs/adr/0003-idempotencia-bronze.md).

**Quarentena**: todo registro rejeitado é gravado com a linha original, o número
da linha, o motivo e o lote de origem. A chave depende só do lote
(`quarantine/sensor_readings/batch=<hash do arquivo>.jsonl`), então reprocessar
o mesmo arquivo reescreve o mesmo objeto, em qualquer dia.

## 8. Catálogo NoSQL

Resumo; o detalhamento está em [docs/modelagem_nosql.md](docs/modelagem_nosql.md)
e em [ADR-0002](docs/adr/0002-nosql-mongodb-documento.md).

**MongoDB, um documento por máquina, com os sensores embutidos.** O padrão de
acesso dominante — dado um `sensor_id`, obter máquina, linha e limiares — ocorre
uma vez por leitura ingerida e é resolvido com uma única leitura indexada, sem
join. Chave-valor não atenderia as consultas por linha e por tipo; colunar
exigiria uma tabela por consulta num catálogo que é pequeno e muda pouco; grafo
não se justifica numa hierarquia fixa de dois níveis.

As faixas normais e os limiares de alerta ficam **no catálogo**, não no código:
são eles que alimentarão o detector de anomalias da Entrega 3.

> **Contrato de cada camada** — grão, chave, particionamento, estratégia de
> escrita e o esquema completo de todas as tabelas (Bronze, Silver, Gold e as
> quarentenas): [docs/camadas.md](docs/camadas.md).

## 9. Camada Silver

`spark/jobs/bronze_to_silver.py` · `s3://lakehouse/silver/sensor_readings/dt=…/`

| Etapa | O que faz |
|---|---|
| Deduplicação | uma linha por `reading_id`, olhando a Bronze **inteira** (não só o dia processado), mantendo a ingestão mais antiga; desempate determinístico por `event_time`, `batch_id` |
| Tipagem | esquema explícito na Bronze; `event_time` como timestamp UTC, valores como double |
| Padronização de unidades | normaliza a grafia (`°C`, `mm/s`, `W`…) e **converte** o valor para a unidade canônica do catálogo (fahrenheit/kelvin → celsius, psi/kPa/mbar → bar, in/s → mm/s, W → kW). Valor e unidade originais ficam em `raw_value`/`raw_unit` |
| Nulos e inválidos | `value` nulo → `null_value`; NaN ou infinito → `invalid_value` |
| Conformidade com o catálogo | join em *broadcast* com o MongoDB por `sensor_id`. Reprova `unknown_sensor`, `catalog_mismatch` (máquina/linha/tipo divergem), `unit_mismatch` (unidade sem conversão conhecida) e `inactive_sensor`. Reprovadas vão para `quarantine/silver_sensor_readings/`, com o motivo |
| Fora de faixa | **sinalizado, não descartado**: `out_of_normal_range` e `alert_breach`. Um valor anormal é exatamente o que o detector da Entrega 3 precisa ver |
| Enriquecimento | `line_name`, `machine_model`, intervalo de amostragem, faixa normal e limiares de alerta (do catálogo); `event_hour` |
| Linhagem | mantém `batch_id`, `source_file`, `ingested_at` da Bronze e acrescenta `processed_at` |

Com o contrato atual (v1/v2), que só aceita as unidades canônicas, a conversão
é um no-op na prática: a Bronze já recusa outras unidades. Ela existe para um
contrato futuro ou um sensor de outro fornecedor, e é coberta por
`test_silver_padroniza_unidades`.

A Bronze só verifica o **contrato** (formato); a Silver verifica a **coerência
com o mundo real** (o sensor existe? pertence a essa máquina? mede nessa
unidade?). São duas barreiras diferentes, e cada uma tem sua quarentena.

O gabarito do simulador (`injected_anomaly`, `anomaly_type`) é preservado na
Silver para **avaliar** o detector da Entrega 3 — nunca entra nas agregações
nem nas regras de status.

## 10. Camada Gold

`spark/jobs/silver_to_gold.py` · `s3://lakehouse/gold/<tabela>/dt=…/`

| Tabela | Grão | Principais colunas | Responde |
|---|---|---|---|
| `sensor_hourly` | sensor × hora | n, média, mín, máx, desvio, p95, fora da faixa, violações de alerta, faixa e limiares | como cada grandeza evoluiu ao longo do dia? |
| `machine_daily` | máquina × dia | leituras, completude, **disponibilidade**, % fora da faixa, % de alertas, médias/picos por grandeza, energia estimada (kWh), `health_status` | quais máquinas precisam de atenção? |
| `line_hourly` | linha × hora | máquinas reportando, **disponibilidade**, médias e picos por grandeza, fora da faixa, alertas | como cada linha se comportou ao longo do dia? |
| `line_daily` | linha × dia | disponibilidade média e da pior máquina, completude, alertas, energia, picos, máquinas em atenção/críticas | qual linha está pior hoje? |
| `data_quality_daily` | dia | linhas na Silver, reprovadas no catálogo, motivos, taxa de reprovação | quanto do que chegou foi aproveitado? |

**Completude** = leituras recebidas ÷ esperadas, onde as esperadas saem da
janela observada no dia dividida pelo intervalo de amostragem de cada sensor
(do catálogo). Fica em ~99% porque ~1% das linhas do simulador são inválidas e
param na quarentena da Bronze.

**Disponibilidade** = janelas de 15 min disponíveis ÷ janelas planejadas. A
máquina está disponível numa janela quando **todos** os seus sensores
reportaram **e** nenhuma leitura violou o limiar de alerta. As janelas
planejadas são aquelas em que a planta reportou; se a máquina ficou muda numa
delas, essa janela conta como indisponível. Com isso a métrica captura as duas
paradas que os dados permitem observar: sem dado e operando além do limite.

**Status de saúde** (`health_status`), regras explícitas e proporcionais ao
volume — com 1 leitura/min durante 24 h, contagens absolutas deixariam toda
máquina "crítica":

| Status | Regra |
|---|---|
| `critico` | > 1% das leituras violando limiar de alerta **ou** completude < 90% **ou** disponibilidade < 80% |
| `atencao` | > 0,25% violando alerta **ou** > 2% fora da faixa normal **ou** completude < 95% **ou** disponibilidade < 95% |
| `ok` | nenhuma das anteriores |

Essas regras são um placar descritivo do dia, não um detector: o detector
estatístico (que olha a série, não só os limiares) é escopo da Entrega 3.

## 11. Orquestração (Airflow)

`airflow/dags/acmetech_lakehouse.py` · Airflow 3.1, `standalone`, LocalExecutor, Postgres

| Tarefa | Comando | Observação |
|---|---|---|
| `seed_catalog` | `catalog/seed_catalog.py` | idempotente (upserts); roda em paralelo com `simulate` |
| `simulate` | `simulator/simulator.py` | 24 h do dia alvo; **semente derivada do dia**, então os `reading_id` são sempre os mesmos |
| `ingest_bronze` | `ingest/ingest_bronze.py` | a ingestão da Entrega 1, sem alteração |
| `bronze_to_silver` | `spark/jobs/bronze_to_silver.py --dates DIA` | Spark local, S3A |
| `silver_to_gold` | `spark/jobs/silver_to_gold.py --dates DIA` | Spark local, S3A |
| `quality_checks` | `spark/jobs/quality_checks.py --dates DIA` | sem *retry*: uma falha aqui é dado inconsistente, não instabilidade |
| `cleanup` | `rm` do arquivo intermediário | só roda se tudo passou; numa falha o arquivo fica para depuração |

- **Dia alvo:** parâmetro `dia` no disparo manual (reprocessamento/backfill);
  sem ele, o último dia completo (ontem). O agendamento é `@daily`, `catchup=False`,
  `max_active_runs=1`.
- **Parâmetros** do disparo (com validação na UI): `machines`, `lines`,
  `interval`, `anomaly_rate`, `invalid_rate`.
- **Falhas:** 2 *retries* com 1 min de intervalo e *timeout* de 30 min por tarefa.
- **Idempotência ponta a ponta:** simulador determinístico + Bronze
  ler-mesclar-sobrescrever + Silver/Gold com sobrescrita dinâmica de partição
  ([ADR-0005](docs/adr/0005-silver-gold-sobrescrita-dinamica.md)). "Clear" em
  qualquer tarefa ou no DAG inteiro é seguro.
- Os jobs são **scripts comuns**: o DAG só os chama. Rodam iguais fora do
  Airflow (`make silver`, `make gold`, `make quality`) e nos testes.

## 12. Dashboard

`dashboard/app.py` · Streamlit · http://localhost:8501

Lê **somente** a Gold — se um número aparece no painel, ele passou pelas
verificações de qualidade do DAG. Quatro blocos, filtrados por dia e linha:

1. **Saúde do parque** — KPIs do dia (máquinas em atenção/críticas, leituras,
   violações de alerta, energia estimada, disponibilidade média), tabela por máquina ordenada por
   gravidade e a evolução do status ao longo dos dias.
2. **Linhas de produção** — por linha: disponibilidade média e da pior
   máquina, alertas, picos, energia e máquinas por status; e a disponibilidade
   hora a hora de cada linha.
3. **Séries horárias por sensor** — média, faixa mínimo–máximo da hora, faixa
   normal do catálogo e limiar de alerta, com *tooltip* (n, p95, violações).
4. **Qualidade de dados** — leituras aproveitadas × reprovadas no catálogo por
   dia, taxa de reprovação e os motivos.

## 13. Decisões de arquitetura

| ADR | Decisão |
|---|---|
| [0001](docs/adr/0001-object-storage-seaweedfs.md) | SeaweedFS como object storage S3 (MinIO foi arquivado) |
| [0002](docs/adr/0002-nosql-mongodb-documento.md) | MongoDB (documento) para o catálogo, sensores embutidos |
| [0003](docs/adr/0003-idempotencia-bronze.md) | Idempotência por ler-mesclar-sobrescrever |
| [0004](docs/adr/0004-versionamento-do-contrato.md) | Contrato versionado: v1 e v2 validadas lado a lado |
| [0005](docs/adr/0005-silver-gold-sobrescrita-dinamica.md) | Silver/Gold em Parquet com sobrescrita dinâmica de partição (Delta/Iceberg adiados) |
| [0006](docs/adr/0006-spark-local-no-airflow.md) | Spark em modo local dentro do Airflow, JARs S3A embutidos na imagem |
| [0007](docs/adr/0007-kafka-kraft-e-semantica-entrega.md) | Kafka 3.9 em modo KRaft, chave `machine_id`, *at-least-once* + idempotência Bronze |
| [0008](docs/adr/0008-janelas-watermark-e-streaming.md) | Janelas deslizantes por sensor e watermark de 120 s por `event_time` |
| [0009](docs/adr/0009-detector-anomalias-regras-e-metricas.md) | Detector em 3 regras (`stuck`, `drift`, `spike`) com limiares do MongoDB |
| [0010](docs/adr/0010-integracao-api-clima-resiliencia.md) | Open-Meteo com *token bucket*, *retry/backoff+jitter* e fallback `unavailable` |

## 14. O que mudamos em relação ao starter kit

| Área | Starter kit | Aqui |
|---|---|---|
| Credenciais | `config/s3.json` com o segredo **versionado** | renderizado em runtime a partir do `.env`; nenhum segredo no Git |
| Variáveis | ausência silenciosa | `${VAR:?mensagem}` — falha na hora, dizendo o que falta |
| Bucket | criado pelo código da ingestão | serviço de bootstrap no Compose, com `depends_on: service_healthy` |
| Healthcheck do Mongo | `ping` anônimo | autenticado, provando que o usuário do `.env` existe |
| `inject_anomaly` | `TODO`, devolvia a leitura intacta | três tipos de episódio com estado, mais o gabarito `anomaly_type` |
| Registros inválidos | inexistentes | `--invalid-rate` com sete tipos de violação |
| `write_partition` | `TODO`, levantava `NotImplementedError` | Parquet com esquema explícito, mesclagem e dedupe |
| Rejeitados | impressos em stderr e perdidos | gravados na quarentena, com motivo e linhagem |
| Contrato | v1 fixa | v1 e v2, validadas por `schema_version` |
| Catálogo | inexistente | coleções, validador `$jsonSchema`, índices e consultas |
| Testes | inexistentes | 32 testes unitários + smoke tests ponta a ponta das Entregas 1 e 2 |

## 15. Limitações conhecidas

- Silver e Gold em Parquet puro: sem transações ACID nem *time travel*. Um job
  interrompido no meio da escrita pode deixar a partição do dia incompleta até
  a próxima execução; `quality_checks` reprova a execução nesse caso
  ([ADR-0005](docs/adr/0005-silver-gold-sobrescrita-dinamica.md)).
- A deduplicação da Silver lê a coluna `reading_id` da Bronze inteira a cada
  execução. Barato no volume atual; num histórico de anos pediria um índice de
  ids ou um formato com `MERGE`.
- A ingestão Bronze (Entrega 1) continua single-node e em memória, e reescreve
  a partição a cada lote. Um dia de simulação (~35 mil leituras) cabe com folga.
- Spark em `local[*]` dentro do Airflow: escala até os núcleos e a memória de
  um contêiner ([ADR-0006](docs/adr/0006-spark-local-no-airflow.md)).
- Ambiente de desenvolvimento local: sem TLS entre serviços e o Airflow abre
  sem login (`SIMPLE_AUTH_MANAGER_ALL_ADMINS`).
- O simulador escreve em arquivo; a produção para o Kafka chega na Entrega 3
  (o modo `--realtime` já existe pensando nisso).

## 16. Uso de ferramentas de IA

O enunciado (seção 9) exige a declaração **no relatório técnico** (seção 10).
Registro consolidado para todo o projeto:

- **Entrega 1 e Entrega 2:** apoio de assistente de IA (Claude) para estruturar o
  esqueleto dos scripts Python/Spark, DAG do Airflow, dashboard Streamlit,
  testes unitários e documentação (`AGENTS.md`, ADRs e README), com validação
  e execução real pelo grupo.
- **Entrega 3:** apoio de assistente de IA (Gemini / Antigravity) na
  implementação dos módulos de streaming Kafka, detector de anomalias, cliente
  resiliente Open-Meteo, validações de qualidade, testes automatizados, ADRs e
  rascunho do relatório técnico e roteiro da demonstração; toda a lógica,
  métricas e decisões arquiteturais foram revisadas e validadas pelo grupo.

## 17. Entrega 3 — Streaming, alertas, clima e qualidade

### 17.1 Streaming com Kafka e detector de anomalias

Tópicos criados automaticamente pelo serviço `kafka-init` (`apache/kafka:3.9.0`
em modo KRaft): `sensor-readings` (chave `machine_id`, 3 partições),
`sensor-alerts` (1 partição) e `sensor-readings-dlq` (1 partição).

Produtor em tempo real (com anomalia forçada para demonstração ao vivo):

```sh
python simulator/simulator.py --machines 6 --lines 2 --interval 1 --realtime --force-anomaly spike --force-machine M-001 | python streaming/producer.py
```

Consumidor de streaming (`stream-processor` no Compose, ou manual):

```sh
python streaming/stream_processor.py --engine python
# ou com Spark Structured Streaming (janela deslizante + watermark):
python streaming/stream_processor.py --engine spark --once
```

Avaliação do detector contra o gabarito (`injected_anomaly` / `anomaly_type`,
usado **apenas** na métrica, nunca na detecção):

```sh
python streaming/evaluate_detector.py --machines 6 --lines 2 --interval 60 --seed 20260301
```

Saída real da execução sobre 1 dia completo (34.560 leituras):

```
Avaliação do detector (34560 leituras, 1257 alertas):
  Global (qualquer anomalia): precisão=99.52%  recall=73.24%  F1=84.38%  (TP=1251 FP=6 FN=457)
  spike : suporte=   51  prec=97.92%  rec=92.16%  F1=94.95%  | episódios=25 (rec_ep=100.00%)
  drift : suporte= 1009  prec=98.62%  rec=63.83%  F1=77.50%  | episódios=28 (rec_ep=96.43%)
  stuck : suporte=  648  prec=100.00%  rec=85.80%  F1=92.36%  | episódios=23 (rec_ep=100.00%)
```

### 17.2 Integração por API externa (Open-Meteo)

Coleta horária para Belo Horizonte (`-19.92, -43.94`) com *token bucket*,
*retry* exponencial + *jitter*, validação via `contracts/weather_reading.v1.schema.json`
e degradação graciosa:

```sh
python integrations/weather_client.py --date 2026-03-01
python integrations/weather_client.py --date 2026-03-01 --simulate-failure
```

Saídas reais observadas:

```
clima dt=2026-03-01: status=ok tentativas=1 linhas=24
clima dt=2026-03-01: status=unavailable tentativas=1 linhas=24 motivo=Falha simulada da API externa (--simulate-failure)
```

### 17.3 Validações explícitas de qualidade

```sh
python quality/validations.py --date 2026-03-01
```

Saída real observada na camada de clima (`dt=2026-03-01`):

```
  ok     [weather_entry/schema] contrato_json_clima: 0 registro(s) inválidos em 24
  ok     [weather_entry/range] faixa_fisica_clima: 0 hora(s) fora da faixa física climática
  ok     [weather_entry/completeness] completude_horaria_clima: 24/24 horas (24 ok, 0 unavailable)
```

Testes unitários sem Docker (`pytest` em ambiente Windows sem Java 17/21):

```
.venv\Scripts\python.exe -m pytest -q tests/test_ingest.py tests/test_simulator.py tests/test_detector.py tests/test_weather_client.py tests/test_streaming.py tests/test_quality_validations.py
.............................................                            [100%]
45 passed in 3.24s
```

Smoke test ponta a ponta da Entrega 3 (contra `docker compose up -d --wait`):

```sh
./scripts/smoke_test_e3.sh 2026-03-01
```

Saída real, com a plataforma subida do zero (`docker compose down -v` e
`docker compose up -d --wait`, ~51 s):

```
== 1. Kafka e tópicos
  ok tópico sensor-readings existe
  ok tópico sensor-alerts existe
  ok tópico sensor-readings-dlq existe
== 2. Catálogo e produção de eventos (com spike forçado + inválido)
  ok mensagens publicadas em sensor-readings
== 3. Aguardando processamento de streaming e verificando alertas/DLQ
  ok alerta emitido em sensor-alerts
  ok registro inválido encaminhado para sensor-readings-dlq
== 4. API externa de clima (normal e falha simulada)
  ok falha simulada degradou para unavailable sem quebrar
  ok clima gravado em bronze/weather_readings e silver/weather_hourly
== 5. Validações explícitas de entrada e avaliação do detector
  ok validações registradas em gold/data_quality_runs
  ok avaliação contra gabarito concluída

Entrega 3: todas as verificações passaram.
```

Anomalia injetada ao vivo (passo 9 do roteiro: `--realtime --force-anomaly spike`),
log real do `stream-processor`:

```
ALERTA [spike/critical] M-001-TMP: Pico em M-001-TMP: 83.161 celsius fora do limiar [51.5, 78.5] (latência=210.0ms)
```

Validação de entrada da Bronze no DAG (`quality_entry`, `dt=2026-03-01`). A faixa
física tolera até 1% de leituras fora do limite, porque leituras isoladas fora
dele são anomalias reais do equipamento (o simulador gera vibração negativa em
`spike`/`drift`), e não lixo de ingestão:

```
  ok     [bronze_entry/schema] contrato_json_leituras: 0 registro(s) fora do contrato em 39121
  ok     [bronze_entry/range] faixa_fisica_sensores: 32 leitura(s) fora dos limites físicos (0.08%; tolerância 1%)
  ok     [bronze_entry/completeness] completude_campos_e_volume: nulos_criticos=0, completude=1.0
```

![Dashboard da Entrega 3](docs/img/dashboard_e3.png)

## 18. Submissão (checklist do roteiro)

Entrega 1 — tag `entrega-1` (já enviada).
Entrega 2 — tag `entrega-2` (já enviada).

Entrega 3 (situação verificada em 18/12/2026):

- [x] Código de streaming Kafka KRaft (tópicos com chave `machine_id`), janela deslizante com watermark e alertas em `sensor-alerts`
- [x] Detector medido contra o gabarito: precisão 99,52%, recall 73,24% (recall por episódio 96–100%)
- [x] Cliente Open-Meteo com token bucket, retry/backoff+jitter, validação de schema e fallback `unavailable`
- [x] Validações de schema, faixa e completude na entrada das camadas, registradas em `gold/data_quality_runs`
- [x] ADRs 0007 a 0010 e contratos `sensor_alert.v1` e `weather_reading.v1`
- [x] `docs/camadas.md`, `AGENTS.md`, `README.md`, `docs/relatorio_final.md`, `docs/roteiro_demo.md`
- [x] `pytest -q tests`: 56 testes passando
- [x] Plataforma sobe do zero seguindo este README; `smoke_test.sh`, `smoke_test_e2.sh 2026-03-01` e `smoke_test_e3.sh 2026-03-01` passando
- [x] Relatório e roteiro exportados para PDF (`docs/entrega3/`)
- [ ] Tag `entrega-3` (criar a release no GitHub depois do merge)
- [ ] Vídeo de plano B da demo
