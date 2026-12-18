# Projeto Integrador — Relatório Técnico Final

**Grupo:** AcmeTech Dados · **Repositório:** https://github.com/claudiogpt/projeto-integrador-iot  
**Integrantes:** Cláudio Augusto (835748), Henri Ramos (1485009)

---

## 1. Resumo

A plataforma **AcmeTech** implementa um pipeline ponta a ponta para monitoramento de sensores industriais (temperatura, vibração, pressão e potência) combinando processamento *batch* em arquitetura Medallion e processamento de eventos em tempo quase real. Os dados gerados pelo simulador são validados contra contratos JSON versionados (`v1`/`v2`), armazenados em camadas Parquet no SeaweedFS (`4.47`), enriquecidos com catálogo de máquinas no MongoDB (`7.0.25`) e dados climáticos da API Open-Meteo, processados com Apache Spark (`4.0.1`), orquestrados pelo Apache Airflow (`3.1.8`) e consumidos em streaming pelo Apache Kafka (`3.9.0`, modo KRaft). Em validação sobre um dia completo simulado (34.560 leituras), o detector de anomalias atingiu precisão global de **99,52%** (apenas 6 falsos positivos), com recall de episódio de **100%** para `spike` e `stuck` e **96,43%** para `drift`.

---

## 2. Arquitetura

```mermaid
flowchart LR
  SIM["Simulador Python\n(batch & --realtime)"] -->|JSONL| ING["Ingestão Bronze\n(JSON Schema + dedupe)"]
  SIM -->|key = machine_id| KAFKA["Apache Kafka 3.9\n(KRaft: sensor-readings)"]
  KAFKA --> STR["Consumidor Streaming\n(watermark 120s + janela deslizante)"]
  STR -->|inválidos| DLQ["sensor-readings-dlq\n+ Quarentena Stream"]
  STR -->|anomalias| AL["sensor-alerts\n+ Gold sensor_alerts"]
  STR -->|válidos idempotente| BRONZE["Bronze S3\n(SeaweedFS 4.47)"]
  ING --> BRONZE
  ING -->|rejeitados| QB["Quarentena Bronze"]
  BRONZE --> SIL["Spark Silver\n(dedupe + unidades + catálogo)"]
  CAT["MongoDB 7.0.25\n(catálogo & limiares P3)"] --> SIL
  CAT --> STR
  SIL -->|rejeitados| QS["Quarentena Silver"]
  API["API Open-Meteo\n(retry/backoff + token bucket)"] --> CLIMA["Bronze/Silver Clima"]
  SIL --> GOLD["Spark Gold\n(sensor/machine/line/quality/weather)"]
  CLIMA --> GOLD
  GOLD --> DASH["Dashboard Streamlit 1.68"]
  AF["Apache Airflow 3.1.8\n(orquestração diária)"] -.-> ING
  AF -.-> API
  AF -.-> SIL
  AF -.-> GOLD
```

| Componente | Tecnologia / Versão | Papel |
|---|---|---|
| Object storage | SeaweedFS `4.47` | Armazenamento S3 das camadas Bronze, Silver, Gold e quarentenas (substitui MinIO, arquivado em 2026) |
| NoSQL | MongoDB `7.0.25` | Catálogo de linhas, máquinas e sensores embutidos, com faixas normais e limiares de alerta |
| Processamento | Apache Spark `4.0.1` + Python `3.12` | Transformações Bronze → Silver → Gold, reconciliação e caminho Structured Streaming |
| Orquestração | Apache Airflow `3.1.8` + Postgres `16` | DAG diário idempotente (`acmetech_lakehouse`), coleta de clima e validações de entrada |
| Eventos | Apache Kafka `3.9.0` (KRaft) | Mensageria particionada por `machine_id`, alertas em tempo quase real e DLQ |
| Visualização | Streamlit `1.68.0` | Painel executivo e operacional lendo exclusivamente a camada Gold |

**Diferença em relação à arquitetura de referência:** substituiu-se o MinIO pelo SeaweedFS (ADR-0001), manteve-se o Spark em modo `local[*]` embutido no contêiner do Airflow (ADR-0006) e validaram-se os eventos Kafka diretamente com os contratos `contracts/*.schema.json` em vez de um Schema Registry separado (ADR-0007) para respeitar o limite de ~6 GB de RAM.

---

## 3. Decisões de arquitetura e *trade-offs*

### 3.1 Decisão 1: SeaweedFS como Object Storage S3 (`ADR-0001`)
- **Contexto:** necessidade de API S3 local em Docker Compose após o arquivamento da edição comunitária do MinIO em 2026.
- **Alternativas consideradas:** MinIO, LocalStack S3, sistema de arquivos local.
- **Escolha e justificativa:** SeaweedFS `4.47` com endpoint S3 (`8333`) e configuração explícita de checksum (`when_required` no `boto3`, `checksum.validation=false` no S3A).
- **Consequências:** compatível com `boto3` e Spark `s3a://`; exige *path-style access* e desabilitar validação de checksums v2 do SDK AWS.

### 3.2 Decisão 2: MongoDB orientado a documentos para o catálogo (`ADR-0002`)
- **Contexto:** o padrão de acesso dominante (P1) exige recuperar máquina, linha e limiares dado um `sensor_id` a cada leitura ingerida.
- **Alternativas consideradas:** Redis (chave-valor), Cassandra (colunar), Neo4j (grafo).
- **Escolha e justificativa:** MongoDB `7.0.25`, um documento por máquina com array embutido de 4 sensores, *extended reference* para linha e índices (`ix_sensor_id` único, `ix_line_status`, `ix_sensor_type`) + validador `$jsonSchema`.
- **Consequências:** P1 e P2 executam com `IXSCAN` sem `$lookup`; atualização de um sensor reescreve o documento pequeno (~2 KB) da máquina.

### 3.3 Decisão 3: Parquet particionado por `dt` com idempotência por camada (`ADR-0003` e `ADR-0005`)
- **Contexto:** reprocessamentos diários e múltiplos lotes no mesmo dia não podem duplicar nem apagar leituras anteriores.
- **Alternativas consideradas:** Delta Lake / Apache Iceberg com `MERGE`, `append` puro, `overwrite` estático.
- **Escolha e justificativa:** Parquet Snappy particionado por `dt` (data UTC do `event_time`). Bronze usa *ler → mesclar → deduplicar por `reading_id` → sobrescrever*; Silver e Gold usam `partitionOverwriteMode=dynamic` sobre `--dates DIA`, com deduplicação global prévia na Bronze.
- **Consequências:** zero dependências extras no Spark 4; ausência de transações ACID nativas é mitigada por *retries* e pela tarefa `quality_checks`.

### 3.4 Decisão 4: Kafka KRaft, semântica *at-least-once* e validação via `contracts/` (`ADR-0007`)
- **Contexto:** adicionar streaming de eventos com ordenação por máquina e validação estrita sem estourar ~6 GB de RAM.
- **Alternativas consideradas:** Kafka + ZooKeeper + Schema Registry dedicado; *exactly-once* transacional.
- **Escolha e justificativa:** `apache/kafka:3.9.0` em modo KRaft (`-Xmx512m`), tópicos `sensor-readings` (chave `machine_id`), `sensor-alerts` e `sensor-readings-dlq`. Semântica *at-least-once* (`acks=all`, commit manual pós-processamento) combinada à idempotência da Bronze por `reading_id`. Contratos validados contra `contracts/sensor_reading.v{1,2}.schema.json`.
- **Consequências:** economia de ~1 GB de RAM e contrato único entre batch e streaming; reentrega eventual é absorvida sem duplicação na Bronze.

### 3.5 Decisão 5: Janelas deslizantes e watermark em `event_time` (`ADR-0008` e `ADR-0009`)
- **Contexto:** o simulador injeta `spike`, `drift` e `stuck`; apenas `spike` é visível em uma leitura isolada.
- **Alternativas consideradas:** janela *tumbling* fixa; detecção apenas por limiar estático.
- **Escolha e justificativa:** `event_time` com **watermark de 120 s** (eventos dentro do limite são reordenados na janela; além de 120 s são descartados e contabilizados em `late_dropped`) e **janela deslizante** por sensor (12 leituras no detector; `10 minutes` com passo `1 minute` no Spark Structured Streaming). Regras ordenadas (`stuck` → `drift` → `spike`) usando limiares do MongoDB.
- **Consequências:** captura `stuck` dentro da faixa normal e `drift` antes de atingir 4,5σ, sem jamais ler `injected_anomaly` como entrada.

---

## 4. Modelagem de dados

- **Catálogo NoSQL (`docs/modelagem_nosql.md`):** coleções `machines` (sensores embutidos e `line` estendida) e `lines`. Padrões P1–P5 atendidos por índices multikey e compostos verificados via `explain()`.
- **Contratos JSON (`contracts/`):** `sensor_reading.v1.schema.json`, `sensor_reading.v2.schema.json` (adiciona `anomaly_type`), `sensor_alert.v1.schema.json` e `weather_reading.v1.schema.json` — todos com `additionalProperties: false`.
- **Lakehouse (`docs/camadas.md`):**
  - **Bronze:** `bronze/sensor_readings`, `bronze/weather_readings` e quarentenas (`quarantine/sensor_readings`, `quarantine/streaming_sensor_readings`).
  - **Silver:** `silver/sensor_readings` (deduplicada, unidades padronizadas para canônica do catálogo, flags `out_of_normal_range`/`alert_breach`), `quarantine/silver_sensor_readings`, `silver/weather_hourly`.
  - **Gold:** `gold/sensor_hourly`, `gold/machine_daily`, `gold/line_hourly`, `gold/line_daily`, `gold/data_quality_daily`, `gold/weather_correlation_hourly`, `gold/sensor_alerts` e `gold/data_quality_runs`.

---

## 5. Pipelines

### 5.1 Batch (Medallion + Airflow)
DAG `acmetech_lakehouse` (`@daily`, `catchup=False`, `max_active_runs=1`, `retries=2`, `retry_delay=1 min`, `timeout=30 min`):
`[seed_catalog, simulate] >> ingest_bronze` e `[ingest_bronze, ingest_weather] >> quality_entry >> bronze_to_silver >> silver_to_gold >> quality_checks >> cleanup`.
O parâmetro `dia` (`YYYY-MM-DD`) permite reprocessamento determinístico porque a semente do simulador deriva do dia (`reading_id` idênticos) e Silver/Gold sobrescrevem dinamicamente apenas `dt=dia`.

### 5.2 Streaming e alertas
- **Tópicos:** `sensor-readings` (3 partições, chave `machine_id`), `sensor-alerts` (1 partição), `sensor-readings-dlq` (1 partição).
- **Regras de detecção (`streaming/detector.py`):**
  1. `stuck`: ≥ 5 leituras consecutivas idênticas (`stddev == 0`).
  2. `drift`: ≥ 8 leituras recentes com `|mean_z| >= 1,4`, ≥ 75% do mesmo lado da média e `|last_z| >= 1,8`.
  3. `spike`: valor fora de `[alert_min, alert_max]` (±4,5σ).
- **Avaliação contra o gabarito (`streaming/evaluate_detector.py`, 34.560 leituras, `seed=20260301`):**

| Tipo | Suporte (leituras) | Precisão | Recall (leitura) | F1 | Episódios | Recall (episódio) |
|---|---|---|---|---|---|---|
| `spike` | 51 | 97,92% | 92,16% | 94,95% | 25 | 100,00% |
| `drift` | 1.009 | 98,62% | 63,83% | 77,50% | 28 | 96,43% |
| `stuck` | 648 | 100,00% | 85,80% | 92,36% | 23 | 100,00% |
| **Global (binário)** | **1.708** | **99,52%** | **73,24%** | **84,38%** | **76** | — |

Falsos positivos totais: **6** em 32.852 leituras normais. O recall por leitura de `drift` (63,83%) ocorre porque os primeiros pontos da rampa linear ainda estão dentro do ruído normal (±1σ).

### 5.3 Integração com API externa
- **Fonte:** Open-Meteo (`archive-api.open-meteo.com` para histórico, `api.open-meteo.com/v1/forecast` para o dia atual), coordenadas de Belo Horizonte (`-19.92, -43.94`).
- **Resiliência (`integrations/weather_client.py`):** *Token Bucket* (2 req/s, capacidade 4), *retry* com *backoff* exponencial + *jitter* (até 3 tentativas para HTTP 429/5xx/rede) e validação contra `weather_reading.v1.schema.json`.
- **Degradação graciosa:** em falha persistente ou `--simulate-failure`, grava 24 linhas horárias com `weather_status="unavailable"` e `error_reason`, mantendo o DAG e a camada Gold funcionais.
- **Execução real (`dt=2026-03-01`):** `status=ok`, 24 horas coletadas em 1 tentativa (temperatura ambiente entre `17,0 °C` e `27,4 °C`; umidade entre `47,0%` e `84,0%`).

---

## 6. Qualidade de dados e testes

- **Barreira 1 — Entrada Bronze / Streaming (`ingest_bronze.py`, `stream_processor.py`):** valida JSON Schema `v1`/`v2` e fuso UTC; inválidos vão para `quarantine/sensor_readings` ou `sensor-readings-dlq` + `quarantine/streaming_sensor_readings`.
- **Barreira 2 — Entrada explícita (`quality/validations.py`):** valida **schema**, **faixa física** e **completude** em `bronze_entry` e `weather_entry`, gravando em `gold/data_quality_runs`. A faixa física tolera até 1% de leituras fora do limite: leituras isoladas fora dele são anomalias reais do equipamento (sinalizadas depois pelo detector e por `alert_breach` na Silver); acima de 1% o problema é sistêmico (unidade trocada) e a entrada é reprovada. Na execução de `2026-03-01`: 32 de 39.121 leituras (0,08%) fora do limite, todas de `spike`/`drift` injetados.
- **Barreira 3 — Conformidade Silver (`bronze_to_silver.py`):** reprova `unknown_sensor`, `catalog_mismatch`, `null_value`, `invalid_value`, `unit_mismatch` e `inactive_sensor` para `quarantine/silver_sensor_readings`.
- **Barreira 4 — Reconciliação Gold (`quality_checks.py`):** valida 8 invariantes e falha o DAG se Silver e Gold divergirem, registrando em `gold/data_quality_runs`.
- **Suíte automatizada (`pytest`):** 46 testes unitários (simulador, ingestão, detector, cliente HTTP com servidor local simulando 429/500, streaming e validações) + 10 testes de jobs Spark em `tests/test_spark_jobs.py` (requerem Java 17/21 ou Docker).

---

## 7. Resultados

- **Volume batch (`2026-03-01`, saída do README Entrega 2):** 34.560 geradas → 34.226 válidas na Bronze/Silver (334 em quarentena por `invalid_rate=0.01`), 576 linhas em `sensor_hourly`, 6 em `machine_daily`, 48 em `line_hourly`, 2 em `line_daily`, tempo do DAG ~1,5 min.
- **Qualidade clima (`2026-03-01`, execução real):** 24/24 horas válidas (`0` fora do schema, `0` fora da faixa física).
- **Execução do zero (`docker compose down -v` → `up -d --wait`):** plataforma completa no ar em ~51 s; `smoke_test.sh`, `smoke_test_e2.sh 2026-03-01` e `smoke_test_e3.sh 2026-03-01` passaram; `pytest`: 56 testes passando.
- **Dashboard (`dashboard/app.py`):** seções 1–4 da Gold e seção 5 com os alertas do streaming e o status da API de clima (no print, `unavailable` porque o ambiente da execução bloqueava a Open-Meteo, demonstrando a degradação graciosa sem quebrar o DAG):

![Dashboard da Entrega 3](img/dashboard_e3.png)
- **Latência ao vivo do alerta no streaming (passo 9 do roteiro, `--realtime --force-anomaly spike`):** `latency_ms=210` entre o `event_time` da leitura e a emissão do alerta em `sensor-alerts`. Saída real do `stream-processor`:

```
ALERTA [spike/critical] M-001-TMP: Pico em M-001-TMP: 83.161 celsius fora do limiar [51.5, 78.5] (latência=210.0ms)
```

---

## 8. Limitações e trabalhos futuros

- Bronze e Silver/Gold em Parquet puro sem transações ACID (mitigado por sobrescrita dinâmica e `quality_checks`; migração futura para Delta/Iceberg).
- Consumidor padrão no Compose usa `--engine python` por restrição de ~6 GB de RAM; o modo `--engine spark` (Spark Structured Streaming) já está implementado para escalar em cluster.
- Ambiente local de desenvolvimento sem TLS entre contêineres e Airflow sem autenticação (`SIMPLE_AUTH_MANAGER_ALL_ADMINS=true`).

---

## 9. Contribuição dos integrantes

| Integrante | Principais contribuições |
|---|---|
| Cláudio Augusto | Infraestrutura Docker, simulador, modelagem NoSQL, ingestão Bronze, jobs Spark Silver/Gold, DAG Airflow, dashboard base, `AGENTS.md` e revisão de PRs |
| Henri Ramos | Decisões de arquitetura, pipeline Kafka KRaft, detector de anomalias e avaliação contra gabarito, cliente resiliente Open-Meteo, validações explícitas de qualidade, suíte de testes da Entrega 3, ADRs 0007–0010, relatório e roteiro da demo |

---

## 10. Uso de ferramentas de IA

Foram utilizadas ferramentas de inteligência artificial generativa como apoio ao desenvolvimento ao longo de todo o projeto:
- **Entregas 1 e 2 (Claude):** apoio na estruturação inicial dos scripts de ingestão Bronze, jobs Spark, DAG do Airflow, dashboard Streamlit, testes unitários e documentação técnica (`AGENTS.md`, `docs/camadas.md` e ADRs `0001`–`0006`).
- **Entrega 3 (Gemini / Antigravity):** apoio na implementação do produtor/consumidor Kafka, detector em janela deslizante, cliente Open-Meteo resiliente, validações de qualidade, novos testes unitários, ADRs `0007`–`0010`, atualização do dashboard/README e redação deste relatório e roteiro. Todo o código, testes e números relatados foram revisados e executados pelo grupo, que domina e defende integralmente a solução.

---

## Apêndice: como executar

```sh
git clone https://github.com/claudiogpt/projeto-integrador-iot.git
cd projeto-integrador-iot
cp .env.example .env
docker compose up -d --wait
python3.12 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
./scripts/smoke_test.sh
./scripts/smoke_test_e2.sh 2026-03-01
./scripts/smoke_test_e3.sh 2026-03-01
# Dashboard: http://localhost:8501 | Airflow: http://localhost:8080
```
