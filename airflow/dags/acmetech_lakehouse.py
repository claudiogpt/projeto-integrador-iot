"""DAG da Entrega 2: simulação → Bronze → Silver → Gold → verificações.

Uma execução processa UM dia de operação da fábrica (o "dia alvo"):

    seed_catalog ─┐
                  ├─▶ ingest_bronze ─▶ bronze_to_silver ─▶ silver_to_gold ─▶ quality_checks
    simulate ─────┘

  * Agendado @daily; cada execução processa o último dia completo (ontem).
  * Disparo manual: informe o parâmetro `dia` (YYYY-MM-DD) para processar um
    dia específico (reprocessamento/backfill). Sem ele, processa ontem.
  * Toda tarefa é idempotente: o simulador usa semente derivada do dia (mesmos
    reading_id), a Bronze mescla e deduplica, e Silver/Gold sobrescrevem só a
    partição do dia. Reexecutar ("Clear") uma tarefa ou o DAG inteiro não
    duplica nada.
  * Os jobs são scripts comuns, chamados por BashOperator: rodam igual pela
    linha de comando, o que facilita depurar fora do Airflow.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

PROJECT = os.environ.get("ACMETECH_HOME", "/opt/acmetech")
WORKDIR = os.environ.get("ACMETECH_WORKDIR", "/tmp/acmetech")


def dia_alvo(params: dict, dag_run) -> str:
    """Dia a processar: o parâmetro `dia`, se informado; senão o último dia
    COMPLETO antes da execução (a execução das 00:00 de 16/03 processa 15/03)."""
    if params.get("dia"):
        return str(params["dia"])
    when = getattr(dag_run, "logical_date", None) or dag_run.run_after
    return (when - timedelta(days=1)).strftime("%Y-%m-%d")


DIA = "{{ dia_alvo(params, dag_run) }}"
ARQUIVO = f"{WORKDIR}/readings_{DIA}.jsonl"

default_args = {
    "owner": "acmetech-dados",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="acmetech_lakehouse",
    description="Simulação → Bronze → Silver → Gold → verificações de qualidade",
    schedule="@daily",
    start_date=datetime(2026, 3, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    user_defined_macros={"dia_alvo": dia_alvo},
    params={
        "dia": Param(None, type=["null", "string"], format="date",
                     description="Dia a processar (YYYY-MM-DD). Vazio = ontem."),
        "machines": Param(6, type="integer", minimum=1, maximum=999),
        "lines": Param(2, type="integer", minimum=1, maximum=99),
        "interval": Param(60, type="integer", minimum=1,
                          description="segundos entre leituras do mesmo sensor"),
        "anomaly_rate": Param(0.002, type="number", minimum=0, maximum=1),
        "invalid_rate": Param(0.01, type="number", minimum=0, maximum=1),
    },
    tags=["acmetech", "entrega-2", "lakehouse"],
    doc_md=__doc__,
) as dag:
    seed_catalog = BashOperator(
        task_id="seed_catalog",
        doc_md="Cria/atualiza o catálogo NoSQL (idempotente: upserts).",
        bash_command=(
            f"cd {PROJECT} && python catalog/seed_catalog.py "
            "--machines {{ params.machines }} --lines {{ params.lines }} "
            "--interval {{ params.interval }}"
        ),
    )

    simulate = BashOperator(
        task_id="simulate",
        doc_md="Gera 24 h de leituras do dia alvo, com semente derivada do dia.",
        bash_command=(
            f"mkdir -p {WORKDIR} && cd {PROJECT} && python simulator/simulator.py "
            "--machines {{ params.machines }} --lines {{ params.lines }} "
            "--interval {{ params.interval }} "
            "--count {{ params.machines * 4 * (86400 // params.interval) }} "
            f"--start {DIA}T00:00:00+00:00 "
            f"--seed {{{{ dia_alvo(params, dag_run) | replace('-', '') }}}} "
            "--anomaly-rate {{ params.anomaly_rate }} --invalid-rate {{ params.invalid_rate }} "
            f"--stats > {ARQUIVO}"
        ),
    )

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        doc_md="Valida o contrato e grava a Bronze (Parquet, dt=), com quarentena.",
        bash_command=f"cd {PROJECT} && python ingest/ingest_bronze.py {ARQUIVO}",
    )

    ingest_weather = BashOperator(
        task_id="ingest_weather",
        doc_md="Consulta Open-Meteo com retry/rate limit e grava clima Bronze/Silver (nunca falha o DAG).",
        bash_command=f"cd {PROJECT} && python integrations/weather_client.py --date {DIA}",
        retries=0,
    )

    quality_entry = BashOperator(
        task_id="quality_entry",
        doc_md="Valida schema, faixa e completude na entrada da Bronze e Clima e registra em Gold.",
        bash_command=f"cd {PROJECT} && python quality/validations.py --date {DIA}",
        retries=0,
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        doc_md="Spark: dedupe, conformidade com o catálogo e enriquecimento.",
        bash_command=f"cd {PROJECT} && python spark/jobs/bronze_to_silver.py --dates {DIA}",
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        doc_md="Spark: agregados por sensor/hora, máquina/dia e qualidade/dia.",
        bash_command=f"cd {PROJECT} && python spark/jobs/silver_to_gold.py --dates {DIA}",
    )

    quality_checks = BashOperator(
        task_id="quality_checks",
        doc_md="Falha a execução se Silver e Gold não reconciliarem.",
        bash_command=f"cd {PROJECT} && python spark/jobs/quality_checks.py --dates {DIA}",
        retries=0,
    )

    cleanup = BashOperator(
        task_id="cleanup",
        doc_md="Remove o arquivo intermediário do simulador (já está na Bronze). "
               "Só roda com tudo verde: numa falha o arquivo fica para depuração.",
        bash_command=f"rm -f {ARQUIVO}",
    )

    [seed_catalog, simulate] >> ingest_bronze
    [ingest_bronze, ingest_weather] >> quality_entry >> bronze_to_silver >> silver_to_gold >> quality_checks
    quality_checks >> cleanup
