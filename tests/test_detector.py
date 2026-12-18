"""Testes unitários do detector de anomalias e da avaliação contra o gabarito."""

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from jsonschema import Draft202012Validator

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from catalog.seed_catalog import machine_document  # noqa: E402
from simulator.simulator import SENSOR_PROFILES, build_fleet, generate  # noqa: E402
from streaming.detector import AnomalyDetector, thresholds_from_machines  # noqa: E402
from streaming.evaluate_detector import evaluate_readings  # noqa: E402

ALERT_CONTRACT = Path(__file__).resolve().parent.parent / "contracts" / "sensor_alert.v1.schema.json"


@pytest.fixture(scope="module")
def alert_validator():
    return Draft202012Validator(json.loads(ALERT_CONTRACT.read_text(encoding="utf-8")))


@pytest.fixture()
def thresholds():
    machines = [
        machine_document("L-01", "M-001", 60.0),
        machine_document("L-02", "M-002", 60.0) | {"status": "maintenance"},
    ]
    return thresholds_from_machines(machines)


def _reading(minute: int, value: float, sensor_id="M-001-TMP", **extra) -> dict:
    ts = datetime(2026, 3, 1, 10, 0, tzinfo=timezone.utc) + timedelta(minutes=minute)
    base = {
        "schema_version": 2,
        "reading_id": f"00000000-0000-4000-8000-{minute:012d}",
        "line_id": "L-01",
        "machine_id": "M-001",
        "sensor_id": sensor_id,
        "sensor_type": "temperature",
        "value": value,
        "unit": "celsius",
        "event_time": ts.isoformat().replace("+00:00", "Z"),
    }
    base.update(extra)
    return base


def test_limiares_ignoram_maquina_inativa(thresholds):
    assert "M-001-TMP" in thresholds
    assert "M-002-TMP" not in thresholds


def test_detecta_spike_e_valida_contrato_alerta(thresholds, alert_validator):
    detector = AnomalyDetector(thresholds)
    # 5 leituras normais e depois um pico bem acima de alert_max (78.5 °C)
    for m in range(5):
        assert detector.process(_reading(m, 65.0 + 0.1 * m)) is None
    alert = detector.process(_reading(5, 92.0))
    assert alert is not None
    assert alert["rule"] == "spike"
    assert alert["severity"] == "critical"
    assert not list(alert_validator.iter_errors(alert))


def test_detecta_stuck_dentro_da_faixa_normal(thresholds, alert_validator):
    detector = AnomalyDetector(thresholds, stuck_min_identical=5)
    alerts = [detector.process(_reading(m, 65.123)) for m in range(5)]
    assert alerts[:4] == [None, None, None, None]
    assert alerts[4] is not None
    assert alerts[4]["rule"] == "stuck"
    assert alerts[4]["severity"] == "warning"
    assert not list(alert_validator.iter_errors(alerts[4]))


def test_detecta_drift_antes_do_limiar_de_alerta(thresholds, alert_validator):
    detector = AnomalyDetector(thresholds)
    # Temperatura normal ~65 ± 3 °C; rampa de +1.8σ até +3.5σ (ainda abaixo de alert_max=78.5)
    alerts = []
    for m in range(10):
        val = 65.0 + (1.2 + 0.25 * m) * 3.0
        res = detector.process(_reading(m, round(val, 3)))
        if res:
            alerts.append(res)
    assert any(a["rule"] == "drift" for a in alerts)
    assert not list(alert_validator.iter_errors(alerts[-1]))


def test_watermark_descarta_evento_muito_atrasado(thresholds):
    detector = AnomalyDetector(thresholds, watermark_seconds=120.0)
    assert detector.process(_reading(10, 65.0)) is None
    # Evento 5 minutos atrás (> watermark de 120 s) mesmo com valor extremo é descartado
    late = detector.process(_reading(4, 150.0))
    assert late is None
    assert detector.late_dropped_count == 1


def test_detector_nunca_usa_gabarito(thresholds):
    detector = AnomalyDetector(thresholds)
    # Mesmo com injected_anomaly=True e anomaly_type="spike", leitura normal não gera alerta
    normal_disguised = _reading(0, 65.0, injected_anomaly=True, anomaly_type="spike")
    assert detector.process(normal_disguised) is None


def test_avaliacao_contra_gabarito_cobre_tres_tipos():
    fleet = build_fleet(6, 2)
    machines = [machine_document(line_id, machine_id, 60.0) for line_id, machine_id in fleet]
    detector = AnomalyDetector(thresholds_from_machines(machines))

    sim_args = SimpleNamespace(
        machines=6, lines=2, interval=60.0, count=6000,
        anomaly_rate=0.01, invalid_rate=0.0, seed=99,
        start=datetime(2026, 3, 1, 0, 0, tzinfo=timezone.utc),
        realtime=False, stats=False, force_anomaly=None,
    )
    readings = [p for p, _ in generate(sim_args) if p is not None]
    report = evaluate_readings(readings, detector)

    assert report["binary"]["precision"] >= 0.90
    assert report["binary"]["recall"] >= 0.55
    for kind in ("spike", "drift", "stuck"):
        assert report["episodes"][kind]["episode_recall_any"] >= 0.80
