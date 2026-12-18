"""Validações explícitas de qualidade na entrada das camadas e registro persistido.

    python quality/validations.py --dates 2026-03-01 [--lake local_dir]

Cobre os três eixos exigidos pelo barema na entrada das camadas:
  * schema: campos obrigatórios, tipos e contrato JSON;
  * faixa: limites físicos plausíveis por grandeza (temperatura, vibração,
    pressão, potência, clima);
  * completude: ausência de nulos críticos e razão recebido / esperado.

Os resultados são persistidos em gold/data_quality_runs/dt=YYYY-MM-DD/ para
auditoria histórica e exibição no dashboard (além do código de saída).
"""

from __future__ import annotations

import argparse
import io
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from ingest.ingest_bronze import ensure_bucket, load_validators, s3_client  # noqa: E402
from integrations.weather_client import load_weather_validator  # noqa: E402

GOLD_QUALITY_RUNS_PREFIX = "gold/data_quality_runs"

# Limites físicos plausíveis por grandeza (independentes da faixa normal ±3σ).
PHYSICAL_BOUNDS: dict[str, tuple[float, float]] = {
    "temperature": (-40.0, 200.0),
    "vibration": (0.0, 100.0),
    "pressure": (0.0, 50.0),
    "power": (0.0, 500.0),
}

# Fração máxima de leituras fora do limite físico antes de reprovar a entrada.
# Leituras isoladas fora do limite são anomalias reais do equipamento (o próprio
# simulador gera vibração negativa em spike/drift) e são o sinal que o detector
# e a Silver (alert_breach) existem para sinalizar: bloquear o DAG por elas
# esconderia exatamente o que se quer ver. Acima de 1% o problema é sistêmico
# (unidade trocada, sensor descalibrado) e aí a entrada é reprovada.
RANGE_TOLERANCE = 0.01

QUALITY_RUN_SCHEMA = pa.schema([
    pa.field("dt", pa.string(), nullable=False),
    pa.field("layer", pa.string(), nullable=False),
    pa.field("category", pa.string(), nullable=False),
    pa.field("check_name", pa.string(), nullable=False),
    pa.field("passed", pa.bool_(), nullable=False),
    pa.field("total_records", pa.int64(), nullable=False),
    pa.field("invalid_records", pa.int64(), nullable=False),
    pa.field("completeness", pa.float64(), nullable=True),
    pa.field("detail", pa.string(), nullable=False),
    pa.field("checked_at", pa.timestamp("ms", tz="UTC"), nullable=False),
])


def validate_sensor_batch(
    readings: Iterable[dict],
    dt: str,
    layer: str = "bronze_entry",
    expected_count: int | None = None,
    checked_at: datetime | None = None,
) -> list[dict]:
    """Valida schema, faixa física e completude na entrada de uma camada de sensores."""
    now = checked_at or datetime.now(timezone.utc).replace(microsecond=0)
    validators = load_validators()
    items = list(readings)
    total = len(items)

    schema_invalid = 0
    range_invalid = 0
    null_critical = 0

    for row in items:
        ver = row.get("schema_version")
        val = validators.get(ver)
        if val is None or any(True for _ in val.iter_errors(row)):
            schema_invalid += 1
        value = row.get("value")
        stype = row.get("sensor_type")
        if value is None or row.get("reading_id") is None or row.get("sensor_id") is None:
            null_critical += 1
        elif isinstance(value, (int, float)) and stype in PHYSICAL_BOUNDS:
            lo, hi = PHYSICAL_BOUNDS[stype]
            if not (lo <= float(value) <= hi):
                range_invalid += 1

    completeness = None
    if expected_count and expected_count > 0:
        completeness = round(min(1.0, total / expected_count), 4)
    elif total > 0:
        completeness = round((total - null_critical) / total, 4)

    return [
        {
            "dt": dt,
            "layer": layer,
            "category": "schema",
            "check_name": "contrato_json_leituras",
            "passed": schema_invalid == 0,
            "total_records": total,
            "invalid_records": schema_invalid,
            "completeness": None,
            "detail": f"{schema_invalid} registro(s) fora do contrato em {total}",
            "checked_at": now,
        },
        {
            "dt": dt,
            "layer": layer,
            "category": "range",
            "check_name": "faixa_fisica_sensores",
            "passed": total > 0 and range_invalid / total <= RANGE_TOLERANCE,
            "total_records": total,
            "invalid_records": range_invalid,
            "completeness": None,
            "detail": (
                f"{range_invalid} leitura(s) fora dos limites físicos "
                f"({range_invalid / total if total else 0:.2%}; tolerância {RANGE_TOLERANCE:.0%})"
            ),
            "checked_at": now,
        },
        {
            "dt": dt,
            "layer": layer,
            "category": "completeness",
            "check_name": "completude_campos_e_volume",
            "passed": total > 0 and null_critical == 0 and (completeness is None or completeness >= 0.90),
            "total_records": total,
            "invalid_records": null_critical,
            "completeness": completeness,
            "detail": f"nulos_criticos={null_critical}, completude={completeness}",
            "checked_at": now,
        },
    ]


def validate_weather_batch(
    rows: Iterable[dict],
    dt: str,
    checked_at: datetime | None = None,
) -> list[dict]:
    """Valida schema, faixa física e completude (24 h) dos registros de clima."""
    now = checked_at or datetime.now(timezone.utc).replace(microsecond=0)
    validator = load_weather_validator()
    items = list(rows)
    total = len(items)

    schema_invalid = 0
    range_invalid = 0
    ok_rows = 0

    for row in items:
        if any(True for _ in validator.iter_errors(row)):
            schema_invalid += 1
        if row.get("weather_status") == "ok":
            ok_rows += 1
            t = row.get("temperature_c")
            h = row.get("relative_humidity_pct")
            p = row.get("precipitation_mm")
            w = row.get("wind_speed_kmh")
            if (
                (t is not None and not (-50.0 <= float(t) <= 60.0))
                or (h is not None and not (0.0 <= float(h) <= 100.0))
                or (p is not None and float(p) < 0.0)
                or (w is not None and float(w) < 0.0)
            ):
                range_invalid += 1

    completeness = round(min(1.0, total / 24.0), 4) if total else 0.0
    return [
        {
            "dt": dt,
            "layer": "weather_entry",
            "category": "schema",
            "check_name": "contrato_json_clima",
            "passed": schema_invalid == 0,
            "total_records": total,
            "invalid_records": schema_invalid,
            "completeness": None,
            "detail": f"{schema_invalid} registro(s) inválidos em {total}",
            "checked_at": now,
        },
        {
            "dt": dt,
            "layer": "weather_entry",
            "category": "range",
            "check_name": "faixa_fisica_clima",
            "passed": range_invalid == 0,
            "total_records": total,
            "invalid_records": range_invalid,
            "completeness": None,
            "detail": f"{range_invalid} hora(s) fora da faixa física climática",
            "checked_at": now,
        },
        {
            "dt": dt,
            "layer": "weather_entry",
            "category": "completeness",
            "check_name": "completude_horaria_clima",
            "passed": total >= 24,
            "total_records": total,
            "invalid_records": max(0, 24 - total),
            "completeness": completeness,
            "detail": f"{total}/24 horas ({ok_rows} ok, {total - ok_rows} unavailable)",
            "checked_at": now,
        },
    ]


def persist_quality_runs(
    results: list[dict],
    lake_local: Path | None = None,
) -> None:
    """Persiste resultados de validação por dt (idempotente por layer+check_name)."""
    by_dt: dict[str, list[dict]] = {}
    for item in results:
        by_dt.setdefault(item["dt"], []).append(item)

    if lake_local is not None:
        for dt, items in by_dt.items():
            part_dir = lake_local / GOLD_QUALITY_RUNS_PREFIX / f"dt={dt}"
            part_dir.mkdir(parents=True, exist_ok=True)
            pq.write_table(_merge_dedup(items, part_dir / "part-0000.parquet"),
                           part_dir / "part-0000.parquet", compression="snappy")
        return

    client = s3_client()
    bucket = os.environ["S3_BUCKET"]
    ensure_bucket(client, bucket)
    for dt, items in by_dt.items():
        key = f"{GOLD_QUALITY_RUNS_PREFIX}/dt={dt}/part-0000.parquet"
        existing_table = None
        try:
            body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
            existing_table = pq.read_table(io.BytesIO(body))
        except Exception:
            existing_table = None
        merged = _merge_dedup_tables(items, existing_table)
        buf = io.BytesIO()
        pq.write_table(merged, buf, compression="snappy")
        client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def _merge_dedup(items: list[dict], path: Path) -> pa.Table:
    existing = pq.read_table(path) if path.exists() else None
    return _merge_dedup_tables(items, existing)


def _merge_dedup_tables(items: list[dict], existing: pa.Table | None) -> pa.Table:
    by_key: dict[tuple[str, str], dict] = {}
    if existing is not None:
        for row in existing.to_pylist():
            by_key[(row["layer"], row["check_name"])] = row
    for row in items:
        by_key[(row["layer"], row["check_name"])] = row
    ordered = [by_key[k] for k in sorted(by_key)]
    return pa.Table.from_pylist(ordered, schema=QUALITY_RUN_SCHEMA)


def main(argv: list[str] | None = None) -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", required=True, help="data alvo (YYYY-MM-DD)")
    parser.add_argument("--local-lake", default=None)
    args = parser.parse_args(argv)

    # Verifica clima e Bronze na S3 ou disco local.
    local = Path(args.local_lake) if args.local_lake else None
    results: list[dict] = []

    if local is not None:
        bronze_file = local / f"bronze/sensor_readings/dt={args.date}/part-0000.parquet"
        if bronze_file.exists():
            rows = pq.read_table(bronze_file).to_pylist()
            for r in rows:
                if isinstance(r.get("event_time"), datetime):
                    r["event_time"] = r["event_time"].isoformat()
            # Remove colunas de linhagem para validar o contrato de entrada.
            clean = [{k: v for k, v in r.items() if k not in ("ingested_at", "source_file", "batch_id") and v is not None} for r in rows]
            results.extend(validate_sensor_batch(clean, args.date, layer="bronze_entry"))
        weather_file = local / f"bronze/weather_readings/dt={args.date}/part-0000.parquet"
        if weather_file.exists():
            wrows = pq.read_table(weather_file).to_pylist()
            for r in wrows:
                for tf in ("observed_hour", "fetched_at"):
                    if isinstance(r.get(tf), datetime):
                        r[tf] = r[tf].isoformat()
            results.extend(validate_weather_batch(wrows, args.date))
    else:
        client = s3_client()
        bucket = os.environ["S3_BUCKET"]
        for layer_name, prefix, fn in (
            ("bronze_entry", f"bronze/sensor_readings/dt={args.date}/part-0000.parquet", validate_sensor_batch),
            ("weather_entry", f"bronze/weather_readings/dt={args.date}/part-0000.parquet", validate_weather_batch),
        ):
            try:
                body = client.get_object(Bucket=bucket, Key=prefix)["Body"].read()
            except Exception:
                continue
            rows = pq.read_table(io.BytesIO(body)).to_pylist()
            if layer_name == "bronze_entry":
                for r in rows:
                    if isinstance(r.get("event_time"), datetime):
                        r["event_time"] = r["event_time"].isoformat()
                clean = [{k: v for k, v in r.items() if k not in ("ingested_at", "source_file", "batch_id") and v is not None} for r in rows]
                results.extend(fn(clean, args.date, layer=layer_name))
            else:
                for r in rows:
                    for tf in ("observed_hour", "fetched_at"):
                        if isinstance(r.get(tf), datetime):
                            r[tf] = r[tf].isoformat()
                results.extend(fn(rows, args.date))

    if results:
        persist_quality_runs(results, lake_local=local)
        for item in results:
            status = "ok    " if item["passed"] else "FALHOU"
            print(f"  {status} [{item['layer']}/{item['category']}] {item['check_name']}: {item['detail']}")
        if not all(r["passed"] for r in results):
            raise SystemExit(1)
    else:
        print(f"nenhuma partição encontrada para dt={args.date}")


if __name__ == "__main__":
    main()
