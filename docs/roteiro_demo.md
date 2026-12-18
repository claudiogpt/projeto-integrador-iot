# Projeto Integrador — Roteiro de Demonstração e Checklists

Este roteiro acompanha o modelo oficial da Entrega 3. A plataforma deve estar **no ar antes do início da apresentação** (`docker compose up -d --wait`). Tenha também um vídeo curto de plano B gravado após rodar `./scripts/smoke_test_e3.sh`.

---

## 1. Roteiro da demonstração ao vivo (12 passos)

| # | Passo | O que será mostrado (comandos, telas e resultado esperado) | Quem conduz |
|---|---|---|---|
| 1 | Visão geral da arquitetura | Exibir diagrama da seção 2 do relatório (`README.md` / slide): fluxo batch (Simulador → Bronze → Silver → Gold → Dashboard) + fluxo streaming (Kafka KRaft → detector em janela → `sensor-alerts` / DLQ) + API Open-Meteo. | [Henri / Cláudio] |
| 2 | Ambiente no ar | Rodar `docker compose ps` mostrando `object-storage`, `catalog-db`, `airflow-db`, `airflow`, `dashboard`, `kafka` e `stream-processor` com status `Up (healthy)`. | [Cláudio] |
| 3 | Simulador gerando leituras (com anomalias) | Rodar `python simulator/simulator.py --machines 6 --lines 2 --count 200 --seed 42 --anomaly-rate 0.05 --invalid-rate 0.05 --stats` e destacar no stderr a separação entre `spike`/`drift`/`stuck` e registros inválidos. | [Cláudio] |
| 4 | Dado bruto na Bronze | Mostrar no SeaweedFS (`aws --endpoint-url http://localhost:8333 s3 ls s3://lakehouse/bronze/sensor_readings/ --recursive`) as partições `dt=AAAA-MM-DD/part-0000.parquet` e a quarentena em `quarantine/sensor_readings/`. | [Cláudio] |
| 5 | Catálogo NoSQL e consulta típica | Rodar `python catalog/example_queries.py` evidenciando `IXSCAN` em `P1` e `P2`, limiares em `P3` e rejeição do validador `$jsonSchema` em `P5`. | [Cláudio] |
| 6 | DAG Airflow: Bronze → Silver → Gold | Abrir Airflow (`http://localhost:8080`), mostrar grafo de `acmetech_lakehouse` (com `ingest_weather` e `quality_entry`) e execução verde para `2026-03-01`. | [Cláudio] |
| 7 | Indicadores no dashboard (camada Gold) | Abrir `http://localhost:8501`, mostrar saúde do parque, linhas de produção, séries por sensor com faixa normal/alerta, qualidade e seção 5 (alertas e clima). | [Henri / Cláudio] |
| 8 | Evento no Kafka e processamento em janela | Listar tópicos (`docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list`) e mostrar logs do `stream-processor` consumindo `sensor-readings` particionado por `machine_id`. | [Henri] |
| 9 | **Anomalia injetada ao vivo → alerta emitido (Clímax)** | Terminal 1 ouvindo alertas: `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic sensor-alerts`. Terminal 2 disparando pico ao vivo: `python simulator/simulator.py --machines 2 --lines 1 --interval 1 --count 20 --realtime --anomaly-rate 0 --force-anomaly spike --force-machine M-001 \| python streaming/producer.py`. Mostrar o alerta JSON chegando em tempo quase real no Terminal 1 e no log do `stream-processor`. | [Henri] |
| 10 | Enriquecimento via API externa (e falha simulada) | Rodar `python integrations/weather_client.py --date 2026-03-01` (`status=ok`, 24 horas) e em seguida `python integrations/weather_client.py --date 2026-03-01 --simulate-failure` (`status=unavailable`), provando que o pipeline e o DAG não quebram. | [Henri] |
| 11 | Testes de qualidade barrando registro inválido | Enviar linha corrompida via `echo '{"schema_version": 2, "reading_id": "truncado' \| python streaming/producer.py` e mostrar a captura no tópico `sensor-readings-dlq`, além de rodar `python quality/validations.py --date 2026-03-01` e `pytest -q tests`. | [Henri] |
| 12 | Limitações e próximos passos | Apresentar seção 8 do relatório (Parquet puro sem ACID vs Delta/Iceberg, Spark local vs cluster, segurança de produção TLS/auth). | [Henri / Cláudio] |

---

## 2. Checklists de submissão (Entrega 3)

- [x] Código de streaming com Kafka (`apache/kafka:3.9.0` KRaft), janelas deslizantes e alertas (`sensor-alerts`)
- [x] Cliente Open-Meteo com *token bucket*, *retry/backoff+jitter*, validação de schema e modo `--simulate-failure`
- [x] Validações explícitas de schema, faixa e completude na entrada das camadas (`quality/validations.py`) gravadas em Gold
- [x] ADRs `0007` a `0010`, `docs/camadas.md`, `AGENTS.md` e `README.md` atualizados
- [x] Rascunho completo do relatório (`docs/relatorio_final.md`) e deste roteiro (`docs/roteiro_demo.md`)
- [x] Rodar `pytest -q tests`, `./scripts/smoke_test.sh`, `./scripts/smoke_test_e2.sh 2026-03-01` e `./scripts/smoke_test_e3.sh 2026-03-01` em máquina com Docker Compose + Java 17/21
- [x] Preencher matrícula e prints reais no relatório e exportar relatório + roteiro para PDF (`docs/entrega3/`)
- [ ] Gravar vídeo curto de plano B da demo funcionando ponta a ponta
- [x] Abrir PR para `main` e revisar com o colega
- [ ] Criar tag `entrega-3`
