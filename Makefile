# Atalhos para os comandos do README. Tudo aqui é opcional: cada alvo é um
# comando único, que pode ser copiado e colado.
.PHONY: help env env-spark up down clean seed queries simulate ingest test smoke \
	pipeline silver gold quality smoke-e2 dashboard \
	weather quality-entry evaluate-detector stream-producer stream-processor smoke-e3

PY ?= .venv/bin/python
MACHINES ?= 6
LINES ?= 2
COUNT ?= 5000
INTERVAL ?= 60
SEED ?= 42
START ?= 2026-03-01T22:00:00
OUT ?= data/readings.jsonl

help:  ## lista os alvos disponíveis
	@grep -E '^[a-z0-9-]+:.*?## ' $(MAKEFILE_LIST) | sed 's/:.*## /\t/' | expand -t22

env:  ## cria o virtualenv e instala as dependências
	python3.12 -m venv .venv && $(PY) -m pip install -q -r requirements.txt

env-spark:  ## acrescenta PySpark e Streamlit ao virtualenv (precisa de Java 17/21)
	$(PY) -m pip install -q -r requirements-spark.txt

up:  ## sobe a plataforma (storage, catálogo, Airflow, dashboard)
	docker compose up -d --wait

down:  ## para a plataforma, preservando os dados
	docker compose down

clean:  ## para a plataforma e APAGA os volumes (lakehouse e catálogo)
	docker compose down -v

seed:  ## cria/atualiza o catálogo de máquinas e sensores no MongoDB
	$(PY) catalog/seed_catalog.py --machines $(MACHINES) --lines $(LINES) --interval $(INTERVAL)

queries:  ## roda as consultas de exemplo do catálogo
	$(PY) catalog/example_queries.py

simulate:  ## gera leituras sintéticas em $(OUT)
	@mkdir -p $(dir $(OUT))
	$(PY) simulator/simulator.py --machines $(MACHINES) --lines $(LINES) \
		--count $(COUNT) --interval $(INTERVAL) --seed $(SEED) --start $(START) \
		--anomaly-rate 0.002 --invalid-rate 0.01 --stats > $(OUT)

ingest:  ## ingere $(OUT) na camada Bronze
	$(PY) ingest/ingest_bronze.py $(OUT)

test:  ## testes unitários (não precisam de Docker)
	$(PY) -m pytest -q tests

smoke:  ## teste ponta a ponta contra a plataforma no ar
	./scripts/smoke_test.sh

# ── Entrega 2 ────────────────────────────────────────────────────────────────
DIA ?= 2026-03-01

pipeline:  ## dispara o DAG no Airflow para DIA (padrão 2026-03-01)
	docker compose exec airflow airflow dags unpause acmetech_lakehouse
	docker compose exec airflow airflow dags trigger acmetech_lakehouse -c '{"dia": "$(DIA)"}'

silver:  ## roda o job Bronze -> Silver fora do Airflow (precisa de env-spark)
	$(PY) spark/jobs/bronze_to_silver.py --dates $(DIA)

gold:  ## roda o job Silver -> Gold fora do Airflow (precisa de env-spark)
	$(PY) spark/jobs/silver_to_gold.py --dates $(DIA)

quality:  ## roda as verificações de qualidade fora do Airflow
	$(PY) spark/jobs/quality_checks.py --dates $(DIA)

smoke-e2:  ## teste ponta a ponta da Entrega 2 (DAG, idempotência, dashboard)
	./scripts/smoke_test_e2.sh $(DIA)

dashboard:  ## roda o dashboard fora do Docker (http://localhost:8501)
	$(PY) -m streamlit run dashboard/app.py

# ── Entrega 3 ────────────────────────────────────────────────────────────────
weather:  ## busca clima Open-Meteo e grava Bronze/Silver de clima
	$(PY) integrations/weather_client.py --date $(DIA)

quality-entry:  ## executa validações explícitas de schema, faixa e completude
	$(PY) quality/validations.py --date $(DIA)

evaluate-detector:  ## mede precisão, recall e F1 do detector contra o gabarito
	$(PY) streaming/evaluate_detector.py --machines $(MACHINES) --lines $(LINES) --interval $(INTERVAL)

stream-producer:  ## envia leituras em tempo real do simulador para o Kafka
	$(PY) simulator/simulator.py --machines $(MACHINES) --lines $(LINES) --interval 1 --realtime | $(PY) streaming/producer.py

stream-processor:  ## executa o consumidor de streaming (Kafka -> alertas + Bronze)
	$(PY) streaming/stream_processor.py --engine python

smoke-e3:  ## teste ponta a ponta da Entrega 3 (Kafka, alertas, API clima, qualidade)
	./scripts/smoke_test_e3.sh $(DIA)
