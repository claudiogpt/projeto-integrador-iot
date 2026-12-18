"""Testes unitários das validações explícitas de qualidade (schema, faixa, completude)."""

import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from quality.validations import (  # noqa: E402
    QUALITY_RUN_SCHEMA,
    persist_quality_runs,
    validate_sensor_batch,
    validate_weather_batch,
)


def _valid_reading(value: float = 65.0, **extra) -> dict:
    row = {
        "schema_version": 2,
        "reading_id": "00000000-0000-4000-8000-000000000001",
        "line_id": "L-01",
        "machine_id": "M-001",
        "sensor_id": "M-001-TMP",
        "sensor_type": "temperature",
        "value": value,
        "unit": "celsius",
        "event_time": "2026-03-01T10:00:00.000Z",
        "injected_anomaly": False,
    }
    row.update(extra)
    return row


def test_validacao_sensores_detecta_schema_e_faixa_fisica():
    rows = [
        _valid_reading(65.0),
        _valid_reading(999.0),  # fora da faixa física [-40, 200]
        {"schema_version": 2, "reading_id": "x"},  # viola schema
    ]
    res = validate_sensor_batch(rows, dt="2026-03-01", expected_count=3)
    by_cat = {r["category"]: r for r in res}
    assert by_cat["schema"]["passed"] is False and by_cat["schema"]["invalid_records"] == 1
    assert by_cat["range"]["passed"] is False and by_cat["range"]["invalid_records"] == 1
    assert by_cat["completeness"]["passed"] is False  # 1 registro sem reading_id/value completo


def test_validacao_sensores_aprovada_e_persistida_idempotente(tmp_path):
    rows = [_valid_reading(64.0 + i * 0.1) for i in range(10)]
    res = validate_sensor_batch(rows, dt="2026-03-01", expected_count=10)
    assert all(r["passed"] for r in res)

    persist_quality_runs(res, lake_local=tmp_path)
    persist_quality_runs(res, lake_local=tmp_path)  # reexecução não duplica linhas

    table = pq.read_table(tmp_path / "gold/data_quality_runs/dt=2026-03-01/part-0000.parquet")
    assert table.schema == QUALITY_RUN_SCHEMA
    assert table.num_rows == 3


def test_validacao_clima_checa_24h_e_limites():
    ok_rows = [
        {
            "schema_version": 1,
            "plant": "AcmeTech BH",
            "latitude": -19.92,
            "longitude": -43.94,
            "observed_hour": f"2026-03-01T{h:02d}:00:00Z",
            "weather_status": "ok",
            "temperature_c": 22.0,
            "relative_humidity_pct": 65.0,
            "precipitation_mm": 0.0,
            "wind_speed_kmh": 10.0,
            "weather_code": 1,
            "source_url": "http://example",
            "error_reason": None,
            "fetched_at": datetime(2026, 3, 1, 12, 0, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z"),
        }
        for h in range(24)
    ]
    res = validate_weather_batch(ok_rows, dt="2026-03-01")
    assert all(r["passed"] for r in res)

    bad_rows = [ok_rows[0] | {"relative_humidity_pct": 150.0}]
    res_bad = validate_weather_batch(bad_rows, dt="2026-03-01")
    by_cat = {r["category"]: r for r in res_bad}
    assert by_cat["range"]["passed"] is False
    assert by_cat["completeness"]["passed"] is False


def test_poucas_leituras_fora_da_faixa_fisica_sao_toleradas():
    """Anomalias isoladas (ex.: vibração negativa num spike) não bloqueiam a entrada."""
    rows = [_valid_reading(64.0) for _ in range(199)] + [_valid_reading(999.0)]
    results = validate_sensor_batch(rows, dt="2026-03-01")
    by_cat = {r["category"]: r for r in results}
    assert by_cat["range"]["invalid_records"] == 1
    assert by_cat["range"]["passed"] is True
