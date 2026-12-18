"""Detector de anomalias em janela deslizante alimentado pelo catálogo NoSQL.

Regras por tipo de anomalia (nunca lê o gabarito injected_anomaly/anomaly_type):

  * stuck: N leituras consecutivas idênticas na janela (desvio-padrão = 0),
    capturando sensores travados mesmo dentro da faixa normal.
  * drift: deslocamento sustentado da média móvel com maioria das leituras
    do mesmo lado e tendência crescente/decrescente na janela deslizante.
  * spike: leitura instantânea fora do limiar de alerta do catálogo (±4,5σ),
    quando não caracterizada como deriva ou travamento.

Limiares vêm do MongoDB (padrão de acesso P3 em docs/modelagem_nosql.md).
Inclui watermark por event_time para descartar eventos atrasados além do limite.
"""

from __future__ import annotations

import math
import os
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable


@dataclass(frozen=True)
class SensorThresholds:
    """Faixas e limiares de um sensor ativo, vindos do catálogo."""

    sensor_id: str
    machine_id: str
    line_id: str
    sensor_type: str
    unit: str
    sampling_interval_s: float
    normal_min: float
    normal_max: float
    alert_min: float
    alert_max: float
    status: str = "active"

    @property
    def mean(self) -> float:
        return (self.normal_min + self.normal_max) / 2.0

    @property
    def stddev(self) -> float:
        # normal_range é média ± 3σ no catálogo (seed_catalog.py).
        return max((self.normal_max - self.normal_min) / 6.0, 1e-6)


def thresholds_from_machines(machines: Iterable[dict]) -> dict[str, SensorThresholds]:
    """Constrói mapa sensor_id -> SensorThresholds a partir de documentos do catálogo."""
    table: dict[str, SensorThresholds] = {}
    for machine in machines:
        if machine.get("status", "active") != "active":
            continue
        machine_id = machine["_id"]
        line_id = machine["line_id"]
        for sensor in machine.get("sensors", []):
            if sensor.get("status", "active") != "active":
                continue
            normal = sensor["normal_range"]
            alert = sensor["alert_threshold"]
            table[sensor["sensor_id"]] = SensorThresholds(
                sensor_id=sensor["sensor_id"],
                machine_id=machine_id,
                line_id=line_id,
                sensor_type=sensor["sensor_type"],
                unit=sensor["unit"],
                sampling_interval_s=float(sensor.get("sampling_interval_s", 60.0)),
                normal_min=float(normal["min"]),
                normal_max=float(normal["max"]),
                alert_min=float(alert["min"]),
                alert_max=float(alert["max"]),
                status=sensor.get("status", "active"),
            )
    return table


def load_thresholds_from_mongo(
    mongo_uri: str | None = None,
    db_name: str | None = None,
) -> dict[str, SensorThresholds]:
    """Carrega a tabela de limiares do MongoDB na subida do detector (padrão P3)."""
    from pymongo import MongoClient

    uri = mongo_uri or os.environ["MONGO_URI"]
    name = db_name or os.environ.get("MONGO_DB", "acmetech")
    client = MongoClient(uri, serverSelectionTimeoutMS=10_000)
    try:
        machines = list(client[name].machines.find({"status": "active"}))
    finally:
        client.close()
    return thresholds_from_machines(machines)


def parse_event_time(raw: str | datetime) -> datetime:
    if isinstance(raw, datetime):
        dt = raw
    else:
        dt = datetime.fromisoformat(str(raw))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _linear_slope(values: list[float]) -> float:
    """Inclinação por mínimos quadrados ao longo do índice da janela."""
    n = len(values)
    if n < 2:
        return 0.0
    x_mean = (n - 1) / 2.0
    y_mean = sum(values) / n
    num = sum((i - x_mean) * (y - y_mean) for i, y in enumerate(values))
    den = sum((i - x_mean) ** 2 for i in range(n))
    return num / den if den > 0 else 0.0


def _stddev(values: list[float]) -> float:
    n = len(values)
    if n < 2:
        return 0.0
    mean = sum(values) / n
    var = sum((v - mean) ** 2 for v in values) / (n - 1)
    return math.sqrt(max(var, 0.0))


class AnomalyDetector:
    """Detector stateful com janela deslizante por sensor e watermark por event_time."""

    def __init__(
        self,
        thresholds: dict[str, SensorThresholds],
        window_size: int = 12,
        window_seconds: float | None = None,
        watermark_seconds: float = 120.0,
        stuck_min_identical: int = 5,
        drift_min_readings: int = 8,
        drift_mean_z: float = 1.4,
        drift_same_sign_ratio: float = 0.75,
    ) -> None:
        self.thresholds = thresholds
        self.window_size = window_size
        self.window_seconds = window_seconds
        self.watermark_seconds = watermark_seconds
        self.stuck_min_identical = stuck_min_identical
        self.drift_min_readings = drift_min_readings
        self.drift_mean_z = drift_mean_z
        self.drift_same_sign_ratio = drift_same_sign_ratio

        self._windows: dict[str, deque[tuple[datetime, float]]] = {}
        self.max_event_time: datetime | None = None
        self.processed_count = 0
        self.late_dropped_count = 0
        self.alerts_count = 0

    def _trim_window(self, sensor_id: str, latest_ts: datetime) -> list[tuple[datetime, float]]:
        buf = self._windows.setdefault(sensor_id, deque(maxlen=self.window_size))
        if self.window_seconds is not None:
            while buf and (latest_ts - buf[0][0]).total_seconds() > self.window_seconds:
                buf.popleft()
        return list(buf)

    def _insert_ordered(self, sensor_id: str, ts: datetime, value: float) -> list[tuple[datetime, float]]:
        buf = self._windows.setdefault(sensor_id, deque(maxlen=self.window_size))
        if not buf or ts >= buf[-1][0]:
            buf.append((ts, value))
        else:
            # Evento atrasado porém dentro do watermark: reordena na janela.
            items = sorted([*buf, (ts, value)], key=lambda item: item[0])
            buf.clear()
            for item in items[-self.window_size:]:
                buf.append(item)
        return self._trim_window(sensor_id, buf[-1][0])

    def _classify(
        self,
        value: float,
        values: list[float],
        thr: SensorThresholds,
    ) -> tuple[str, str, float, float, str] | None:
        """Retorna (rule, severity, stddev_w, slope_w, message) ou None."""
        std_w = round(_stddev(values), 6)
        slope_w = round(_linear_slope(values), 6)

        # 1. Sensor travado: N leituras consecutivas exatamente iguais.
        if len(values) >= self.stuck_min_identical:
            tail = values[-self.stuck_min_identical:]
            if max(tail) == min(tail):
                out_normal = value < thr.normal_min or value > thr.normal_max
                sev = "critical" if out_normal else "warning"
                msg = (
                    f"Sensor {thr.sensor_id} travado em {value} {thr.unit} "
                    f"há {self.stuck_min_identical} leituras consecutivas"
                )
                return "stuck", sev, 0.0, 0.0, msg

        # 2. Deriva lenta (drift): deslocamento sustentado na janela recente.
        if len(values) >= self.drift_min_readings:
            recent = values[-self.drift_min_readings:]
            z_vals = [(v - thr.mean) / thr.stddev for v in recent]
            mean_z = sum(z_vals) / len(z_vals)
            pos_ratio = sum(1 for z in z_vals if z > 0.5) / len(z_vals)
            neg_ratio = sum(1 for z in z_vals if z < -0.5) / len(z_vals)
            same_side = max(pos_ratio, neg_ratio)
            last_z = z_vals[-1]
            # Exige deslocamento médio consistente e tendência coerente no final.
            if (
                abs(mean_z) >= self.drift_mean_z
                and same_side >= self.drift_same_sign_ratio
                and abs(last_z) >= 1.8
                and (mean_z * last_z > 0)
            ):
                sev = "critical" if (value < thr.alert_min or value > thr.alert_max) else "warning"
                direction = "acima" if mean_z > 0 else "abaixo"
                msg = (
                    f"Deriva em {thr.sensor_id}: média da janela {direction} da linha de base "
                    f"({mean_z:+.2f}σ, último={value} {thr.unit})"
                )
                return "drift", sev, std_w, slope_w, msg

        # 3. Pico abrupto (spike): ultrapassa o limiar de alerta do catálogo (±4,5σ).
        if value < thr.alert_min or value > thr.alert_max:
            msg = (
                f"Pico em {thr.sensor_id}: {value} {thr.unit} fora do limiar "
                f"[{thr.alert_min}, {thr.alert_max}]"
            )
            return "spike", "critical", std_w, slope_w, msg

        return None

    def process(self, reading: dict, detected_at: datetime | None = None) -> dict | None:
        """Processa uma leitura validada e devolve um alerta (contrato v1) ou None."""
        self.processed_count += 1
        event_ts = parse_event_time(reading["event_time"])

        if self.max_event_time is not None:
            delay_s = (self.max_event_time - event_ts).total_seconds()
            if delay_s > self.watermark_seconds:
                self.late_dropped_count += 1
                return None
        if self.max_event_time is None or event_ts > self.max_event_time:
            self.max_event_time = event_ts

        sensor_id = reading["sensor_id"]
        thr = self.thresholds.get(sensor_id)
        if thr is None:
            return None

        value = float(reading["value"])
        window = self._insert_ordered(sensor_id, event_ts, value)
        values = [item[1] for item in window]

        classified = self._classify(value, values, thr)
        if classified is None:
            return None

        rule, severity, std_w, slope_w, message = classified
        now = detected_at or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        latency_ms = max(0.0, round((now - event_ts).total_seconds() * 1000.0, 2))
        self.alerts_count += 1

        return {
            "schema_version": 1,
            "alert_id": str(uuid.uuid4()),
            "rule": rule,
            "severity": severity,
            "reading_id": reading.get("reading_id"),
            "line_id": reading["line_id"],
            "machine_id": reading["machine_id"],
            "sensor_id": sensor_id,
            "sensor_type": reading["sensor_type"],
            "unit": reading["unit"],
            "value": value,
            "event_time": event_ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "detected_at": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "latency_ms": latency_ms,
            "window_start": window[0][0].isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "window_end": window[-1][0].isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "window_size": len(window),
            "baseline_mean": round(thr.mean, 4),
            "threshold_min": thr.alert_min,
            "threshold_max": thr.alert_max,
            "stddev_in_window": std_w,
            "slope_in_window": slope_w,
            "message": message,
        }
