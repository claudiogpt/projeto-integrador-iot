"""Testes unitários do produtor e consumidor de streaming (sem Docker/Kafka)."""

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from catalog.seed_catalog import machine_document  # noqa: E402
from ingest.ingest_bronze import load_validators  # noqa: E402
from streaming.detector import AnomalyDetector, thresholds_from_machines  # noqa: E402
from streaming.producer import extract_partition_key, publish_lines  # noqa: E402
from streaming.stream_processor import (  # noqa: E402
    alerts_to_table,
    persist_alerts_local,
    process_batch_records,
    validate_raw_message,
)


class FakeSink:
    def __init__(self) -> None:
        self.messages: list[tuple[str, bytes, bytes]] = []
        self.flushes = 0

    def produce(self, topic: str, key: bytes, value: bytes) -> None:
        self.messages.append((topic, key, value))

    def flush(self, timeout: float = 10.0) -> int:
        self.flushes += 1
        return 0


def _reading_json(minute: int, value: float, machine_id: str = "M-001", **extra) -> str:
    ts = datetime(2026, 3, 1, 12, 0, tzinfo=timezone.utc) + timedelta(minutes=minute)
    payload = {
        "schema_version": 2,
        "reading_id": f"00000000-0000-4000-9000-{minute:012d}",
        "line_id": "L-01",
        "machine_id": machine_id,
        "sensor_id": f"{machine_id}-TMP",
        "sensor_type": "temperature",
        "value": value,
        "unit": "celsius",
        "event_time": ts.isoformat().replace("+00:00", "Z"),
        "injected_anomaly": False,
    }
    payload.update(extra)
    return json.dumps(payload)


def test_produtor_usa_machine_id_como_chave_e_trata_invalidas():
    sink = FakeSink()
    lines = [
        _reading_json(0, 65.0, machine_id="M-001"),
        _reading_json(1, 66.0, machine_id="M-002"),
        '{"schema_version": 2, "reading_id": "truncado',
    ]
    stats = publish_lines(lines, sink=sink, topic="sensor-readings")
    assert stats == {"sent": 3, "invalid_keys": 1}
    assert [k for _, k, _ in sink.messages] == [b"M-001", b"M-002", b"invalid"]
    assert sink.flushes >= 1


def test_validacao_streaming_separa_validas_e_dlq():
    validators = load_validators()
    ok, err = validate_raw_message(_reading_json(0, 65.0), validators)
    assert ok is not None and err is None

    bad_json, err2 = validate_raw_message("{quebrado", validators)
    assert bad_json is None and "json inválido" in err2["error"]

    naive, err3 = validate_raw_message(
        _reading_json(0, 65.0, event_time="2026-03-01T12:00:00"), validators
    )
    assert naive is None and "event_time" in err3["error"]


def test_micro_lote_emite_alerta_dlq_e_grava_bronze_e_gold(tmp_path):
    validators = load_validators()
    thresholds = thresholds_from_machines([machine_document("L-01", "M-001", 60.0)])
    detector = AnomalyDetector(thresholds)

    emitted_alerts: list[dict] = []
    emitted_dlq: list[dict] = []
    bronze_batches: list[tuple[str, int]] = []
    quarantine_batches: list[int] = []

    raw_batch = [
        _reading_json(0, 65.0),
        _reading_json(1, 95.0),  # spike > alert_max
        '{"schema_version": 2, "bad": true}',
    ]
    stats = process_batch_records(
        raw_batch,
        validators=validators,
        detector=detector,
        batch_tag="stream-1-abc",
        emit_alert=emitted_alerts.append,
        emit_dlq=emitted_dlq.append,
        write_bronze_fn=lambda dt, part, tag, ts: bronze_batches.append((dt, len(part))),
        write_alerts_fn=lambda alerts, tag: persist_alerts_local(alerts, tmp_path, tag),
        write_quarantine_fn=lambda rej, tag, ts: quarantine_batches.append(len(rej)),
    )

    assert stats == {"received": 3, "valid": 2, "rejected": 1, "alerts": 1, "late_dropped": 0}
    assert len(emitted_alerts) == 1 and emitted_alerts[0]["rule"] == "spike"
    assert len(emitted_dlq) == 1
    assert bronze_batches == [("2026-03-01", 2)]
    assert quarantine_batches == [1]

    alerts_parquet = pq.read_table(tmp_path / "gold/sensor_alerts/dt=2026-03-01/part-stream-1-abc.parquet")
    assert alerts_parquet.schema == alerts_to_table(emitted_alerts).schema
    assert alerts_parquet.num_rows == 1


def test_extract_partition_key_fallback():
    assert extract_partition_key('{"machine_id": "M-003"}') == "M-003"
    assert extract_partition_key('{"other": 1}') == "invalid"
    assert extract_partition_key("not json") == "invalid"
