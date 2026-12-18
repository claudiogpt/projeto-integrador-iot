# AGENTS.md — contexto e padrões do projeto para assistentes de IA

Este arquivo é lido automaticamente por várias ferramentas de IA de código
(Claude Code via `CLAUDE.md`, Codex, Cursor e outras). Ele descreve **como este
projeto é feito**, para que código novo siga os mesmos padrões. O README é a
documentação para humanos; aqui está o que um assistente precisa saber antes
de mexer em qualquer coisa.

Para a tarefa da Entrega 3, leia também [docs/entrega3_briefing.md](docs/entrega3_briefing.md).

## 1. O projeto em uma frase

Plataforma de dados para IoT industrial (disciplina Integração de Dados II,
PUC Minas): simulador de sensores → Bronze (Parquet no S3) → Silver → Gold com
Spark, orquestrada por Airflow, catálogo de máquinas no MongoDB e dashboard
Streamlit. A Entrega 3 acrescenta Kafka, streaming, alertas, API externa e
testes de qualidade.

## 2. Mapa do repositório

| Caminho | O que é | Entrega |
|---|---|---|
| `docker-compose.yml` | toda a infraestrutura; sobe com `docker compose up -d --wait` | 1, 2 |
| `.env.example` | modelo de credenciais (o `.env` nunca vai para o Git) | 1, 2 |
| `contracts/sensor_reading.v{1,2}.schema.json` | contrato JSON Schema da leitura de sensor | 1 |
| `contracts/sensor_alert.v1.schema.json` | contrato JSON Schema de alertas de anomalia | 3 |
| `contracts/weather_reading.v1.schema.json` | contrato JSON Schema de observação climática | 3 |
| `simulator/simulator.py` | gerador de leituras (JSON Lines em stdout), com anomalias (`--force-anomaly` para demo) e inválidos | 1, 3 |
| `ingest/ingest_bronze.py` | valida o contrato, grava a Bronze em Parquet (idempotente) e a quarentena | 1 |
| `catalog/seed_catalog.py`, `catalog/example_queries.py` | catálogo NoSQL (MongoDB) e consultas com `explain()` | 1 |
| `streaming/` (`producer.py`, `detector.py`, `stream_processor.py`, `evaluate_detector.py`) | produtor Kafka, detector em janela deslizante, consumidor e avaliação contra gabarito | 3 |
| `integrations/weather_client.py` | cliente Open-Meteo com token bucket, retry/backoff+jitter e fallback `unavailable` | 3 |
| `quality/validations.py` | validações explícitas de schema, faixa e completude com registro em Gold | 3 |
| `spark/common.py` | SparkSession com S3A, caminhos das tabelas, catálogo achatado | 2, 3 |
| `spark/jobs/bronze_to_silver.py` | dedupe, padronização de unidades, conformidade com o catálogo | 2 |
| `spark/jobs/silver_to_gold.py` | `sensor_hourly`, `machine_daily`, `line_hourly`, `line_daily`, `data_quality_daily`, `weather_correlation_hourly` | 2, 3 |
| `spark/jobs/quality_checks.py` | reconciliação Silver × Gold; falha o DAG se divergir e registra em `data_quality_runs` | 2, 3 |
| `airflow/Dockerfile`, `airflow/dags/acmetech_lakehouse.py` | Airflow 3.1 + Java + PySpark + confluent-kafka; DAG diário com clima e validações | 2, 3 |
| `dashboard/app.py` | Streamlit; lê **só** a Gold (incluindo alertas, clima e `data_quality_runs`) | 2, 3 |
| `tests/` | testes unitários (pytest), sem Docker | 1, 2, 3 |
| `scripts/smoke_test.sh`, `smoke_test_e2.sh`, `smoke_test_e3.sh` | testes ponta a ponta contra a plataforma no ar | 1, 2, 3 |
| `docs/camadas.md` | **contrato de cada camada e tópicos Kafka**: grão, chave, partição, esquema | 2, 3 |
| `docs/modelagem_nosql.md` | padrões de acesso e modelo do catálogo | 1 |
| `docs/adr/` | decisões de arquitetura (ADR-0001 a 0010) | 1, 2, 3 |

## 3. Versões fixadas (não trocar sem ADR)

SeaweedFS 4.47 (S3) · MongoDB 7.0.25 · Postgres 16 (metadados do Airflow) ·
Airflow 3.1.8 (Python 3.12) · PySpark 4.0.1 · hadoop-aws 3.4.1 + AWS SDK
bundle 2.24.6 · Java 17 (Temurin) · Apache Kafka 3.9.0 (KRaft) ·
confluent-kafka 2.8.0 · Streamlit 1.68.0 · Python 3.12 no host.
Toda imagem Docker tem tag fixa; nada de `latest`.

## 4. Padrões obrigatórios

**Idempotência acima de tudo.** Rodar qualquer etapa duas vezes com a mesma
entrada produz o mesmo resultado, sem duplicar. Os mecanismos atuais:
- Bronze: ler → mesclar → deduplicar por `reading_id` → sobrescrever a partição (ADR-0003).
- Silver/Gold: sobrescrita dinâmica de partição `dt` (ADR-0005).
- Simulador no DAG: semente derivada do dia → mesmos `reading_id`.
- **Streaming (Entrega 3):** o mesmo princípio vale para reprocessar um tópico ou
  reiniciar um consumidor (offsets/checkpoints e escrita por chave). Tópicos
  fixos do projeto: `sensor-readings` (chave `machine_id`, 3 partições),
  `sensor-alerts` (1 partição) e `sensor-readings-dlq` (1 partição).
- **API externa de clima (Entrega 3):** falha da Open-Meteo nunca derruba o
  DAG ou o pipeline; registra 24 horas com `weather_status="unavailable"` e
  `error_reason`. `WEATHER_API_BASE_URL` permite apontar mock ou simular falha.

**Particionamento por `dt` = data UTC do `event_time`** (não da ingestão),
layout Hive `dt=AAAA-MM-DD/`.

**Contratos explícitos.** JSON Schema versionado em `contracts/` com
`additionalProperties: false`; esquema Parquet explícito (nada de inferência);
contrato de toda tabela nova documentado em `docs/camadas.md`.

**Nada se perde em silêncio.** Registro reprovado vai para uma quarentena com
o **motivo** e a linhagem (`batch_id`, `source_file`), nunca é só descartado.

**Gabarito ≠ detector.** `injected_anomaly` e `anomaly_type` são o gabarito do
simulador. Servem **só** para medir o detector (precisão/recall), **nunca**
como entrada da detecção.

**Limiares no catálogo, não no código.** Faixa normal (±3σ) e limiar de alerta
(±4,5σ) de cada sensor estão no MongoDB (`machines.sensors[].normal_range` e
`alert_threshold`). O detector lê de lá.

**Configuração externa.** Credenciais só por variável de ambiente; scripts
fazem `load_dotenv()`; no Compose, variável obrigatória usa
`${VAR:?mensagem}` para falhar cedo. Dentro da rede do Compose os hosts são
`object-storage:8333` e `catalog-db:27017`; no `.env` do host, `localhost`.

**Scripts independentes do orquestrador.** Todo job é um script com
`argparse` que roda igual pela linha de comando, pelo Airflow e nos testes.
O DAG só chama scripts (`BashOperator`).

**Funções puras testáveis.** A lógica fica em funções que recebem e devolvem
DataFrames/dicts (`transform`, `conform`, `machine_daily`…), testadas sem
Docker. I/O fica nas pontas (`run`, `main`).

## 5. Estilo

- **Português (pt-BR)** em docstrings, comentários, mensagens de log/saída,
  README, ADRs e mensagens de commit. Identificadores de código em inglês.
- Docstring de módulo começa com uma linha de resumo, o comando de uso e as
  **garantias** do componente (ver `ingest/ingest_bronze.py`).
- Comentário explica o **porquê**, não o quê.
- README: cada componente tem uma seção com comando e **saída real** colada
  (nunca inventada). Números no README vêm de execuções de verdade.
- Toda decisão relevante vira um ADR em `docs/adr/NNNN-titulo.md` com
  Status · Entrega / Contexto / Decisão / Consequências / Alternativas consideradas.

## 6. Como verificar antes de abrir PR

```sh
.venv/bin/python -m pytest -q tests          # 55 testes (45 unitários + 10 Spark)
docker compose up -d --wait                  # sobe tudo (primeira vez constrói imagens)
./scripts/smoke_test.sh                      # Entrega 1
./scripts/smoke_test_e2.sh 2026-03-01        # Entrega 2 (dispara o DAG pelo Airflow)
./scripts/smoke_test_e3.sh 2026-03-01        # Entrega 3 (Kafka, alertas, clima, qualidade)
```

Testes do Spark fora do Docker exigem `pip install -r requirements-spark.txt`
e Java 17/21. Mudou `dashboard/app.py`? Reconstrua a imagem
(`docker compose build dashboard`): ela copia o arquivo no build. DAG e jobs
Spark são montados do repositório, então não precisam de rebuild.

## 7. Armadilhas já resolvidas (não reintroduzir)

- **SeaweedFS × checksums do SDK AWS:** boto3 usa
  `request_checksum_calculation="when_required"`; o S3A usa
  `fs.s3a.checksum.validation=false` e `fs.s3a.create.checksum.algorithm=""`.
- **PySpark:** `PYSPARK_PYTHON` aponta para o mesmo interpretador do driver
  (`spark/common.py`), senão dá `PYTHON_VERSION_MISMATCH`.
- **Deduplicação da Silver olha a Bronze inteira** antes de filtrar datas;
  filtrar antes reintroduz duplicatas ao reprocessar um dia.
- **Airflow 3:** imports de `airflow.sdk` e
  `airflow.providers.standard.operators.bash`; em disparo manual
  `logical_date` pode ser `None` (ver `dia_alvo()` no DAG).
- **`cmd | grep -q` com `pipefail`** mata o produtor com BrokenPipe; capture a
  saída antes (ver `scripts/smoke_test.sh`).
- **Memória:** a plataforma usa ~6 GB. Kafka entra em modo KRaft (sem ZooKeeper)
  e com heap limitado para caber em máquina de aluno.

## 8. Regras do trabalho em grupo

- Cada integrante faz commits **com a própria identidade**
  (`git config user.name` / `user.email`): o professor individualiza a nota
  pelos commits. A IA entra como coautor no rodapé do commit, nunca como autor
  no lugar da pessoa.
- Trabalho em branch próprio (`entrega-3/<tema>`), PR para `main`, revisão
  do outro integrante antes do merge.
- Todo uso de IA é declarado na seção 10 do relatório técnico, e o grupo tem
  de saber explicar e defender todo o código entregue.
- Não altere o comportamento das Entregas 1 e 2 sem registrar o motivo (ADR
  ou seção do README) e sem os smoke tests continuarem passando.
