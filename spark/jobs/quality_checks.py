"""Verificações de qualidade pós-carga (última tarefa do DAG).

    python spark/jobs/quality_checks.py --dates 2026-03-01 [--lake s3a://lakehouse]

Falha (exit 1) se alguma regra for violada, o que deixa a execução do DAG
vermelha em vez de publicar no dashboard um dado inconsistente:

  1. a Silver tem leituras para cada data pedida;
  2. nenhum reading_id aparece duas vezes na Silver (em qualquer partição);
  3. toda leitura da Silver tem os campos enriquecidos pelo catálogo;
  4. a Gold reconcilia com a Silver: soma de n_readings por hora = linhas da Silver;
  5. machine_daily tem exatamente uma linha por máquina e dia;
  6. as tabelas por linha de produção reconciliam: soma de n_readings de
     line_hourly = Silver, e soma de n_machines de line_daily = machine_daily;
  7. disponibilidade e completude ficam em [0, 1];
  8. a taxa de reprovação no catálogo fica abaixo do limite (padrão 5%).
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from spark.common import (  # noqa: E402
    GOLD_DATA_QUALITY,
    GOLD_LINE_DAILY,
    GOLD_LINE_HOURLY,
    GOLD_MACHINE_DAILY,
    GOLD_SENSOR_HOURLY,
    SILVER_TABLE,
    build_spark,
    default_lake_root,
    lake_path,
    parse_dates,
)


def run(spark: SparkSession, lake_root: str, dates: list[str] | None,
        max_reject_rate: float = 0.05) -> list[tuple[str, bool, str]]:
    def scoped(table: str):
        frame = spark.read.parquet(lake_path(lake_root, table))
        return frame.where(F.col("dt").cast("string").isin(dates)) if dates else frame

    all_silver = spark.read.parquet(lake_path(lake_root, SILVER_TABLE))
    silver = scoped(SILVER_TABLE)
    hourly = scoped(GOLD_SENSOR_HOURLY)
    daily = scoped(GOLD_MACHINE_DAILY)
    quality = scoped(GOLD_DATA_QUALITY)
    lines_hourly = scoped(GOLD_LINE_HOURLY)
    lines_daily = scoped(GOLD_LINE_DAILY)

    results: list[tuple[str, bool, str]] = []

    present = {str(r.dt) for r in silver.select("dt").distinct().collect()}
    missing = sorted(set(dates or present) - present)
    results.append(("silver tem dados para cada data", not missing,
                    f"faltando: {missing}" if missing else f"{len(present)} data(s)"))

    dupes = all_silver.groupBy("reading_id").count().where("count > 1").count()
    results.append(("reading_id único na silver", dupes == 0, f"{dupes} duplicado(s)"))

    not_enriched = silver.where(
        "line_name is null or normal_min is null or alert_max is null").count()
    results.append(("silver enriquecida pelo catálogo", not_enriched == 0,
                    f"{not_enriched} sem enriquecimento"))

    silver_rows = silver.count()
    gold_rows = hourly.agg(F.coalesce(F.sum("n_readings"), F.lit(0))).collect()[0][0]
    results.append(("gold reconcilia com silver", silver_rows == gold_rows,
                    f"silver={silver_rows} gold={gold_rows}"))

    extra = daily.groupBy("dt", "machine_id").count().where("count > 1").count()
    results.append(("machine_daily: 1 linha por máquina/dia", extra == 0, f"{extra} repetida(s)"))

    line_rows = lines_hourly.agg(F.coalesce(F.sum("n_readings"), F.lit(0))).collect()[0][0]
    machines_in_lines = lines_daily.agg(F.coalesce(F.sum("n_machines"), F.lit(0))).collect()[0][0]
    machine_rows = daily.count()
    results.append(("tabelas por linha reconciliam",
                    line_rows == silver_rows and machines_in_lines == machine_rows,
                    f"line_hourly={line_rows} silver={silver_rows}; "
                    f"line_daily={machines_in_lines} máquinas, machine_daily={machine_rows}"))

    out_of_bounds = daily.where(
        "availability < 0 or availability > 1 or availability is null "
        "or completeness < 0 or completeness > 1").count()
    results.append(("disponibilidade e completude em [0, 1]", out_of_bounds == 0,
                    f"{out_of_bounds} fora do intervalo"))

    worst = quality.agg(F.coalesce(F.max("reject_rate"), F.lit(0.0))).collect()[0][0]
    results.append((f"taxa de reprovação ≤ {max_reject_rate:.0%}", worst <= max_reject_rate,
                    f"pior dia: {worst:.2%}"))
    return results


def main(argv: list[str]) -> None:
    from dotenv import load_dotenv

    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dates", help="datas (dt) separadas por vírgula; vazio = todas")
    parser.add_argument("--lake", default=None)
    parser.add_argument("--max-reject-rate", type=float, default=0.05)
    args = parser.parse_args(argv)

    lake_root = args.lake or default_lake_root()
    spark = build_spark("acmetech-quality-checks", lake_root)
    results = run(spark, lake_root, parse_dates(args.dates), args.max_reject_rate)
    spark.stop()

    for name, ok, detail in results:
        print(f"  {'ok    ' if ok else 'FALHOU'} {name} ({detail})")

    # Registra os resultados na camada Gold quando executando em S3 ou disco.
    if args.dates:
        from datetime import datetime, timezone
        from quality.validations import persist_quality_runs

        now = datetime.now(timezone.utc).replace(microsecond=0)
        for dt in parse_dates(args.dates) or []:
            records = [
                {
                    "dt": dt,
                    "layer": "gold_reconciliation",
                    "category": "reconciliation",
                    "check_name": name.replace(" ", "_")[:48],
                    "passed": bool(ok),
                    "total_records": 1,
                    "invalid_records": 0 if ok else 1,
                    "completeness": 1.0 if ok else 0.0,
                    "detail": detail,
                    "checked_at": now,
                }
                for name, ok, detail in results
            ]
            local_path = None if lake_root.startswith("s3a://") else Path(lake_root)
            persist_quality_runs(records, lake_local=local_path)

    if not all(ok for _, ok, _ in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main(sys.argv[1:])
