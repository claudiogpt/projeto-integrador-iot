"""Testes do cliente resiliente de clima (Open-Meteo), com servidor HTTP fake."""

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from jsonschema import Draft202012Validator

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from integrations.weather_client import (  # noqa: E402
    WEATHER_CONTRACT_PATH,
    ResilientWeatherClient,
    TokenBucketRateLimiter,
    write_weather_layers,
)


def _sample_open_meteo_payload(date_str: str = "2026-03-01") -> dict:
    hours = [f"{date_str}T{h:02d}:00" for h in range(24)]
    return {
        "latitude": -19.92,
        "longitude": -43.94,
        "hourly": {
            "time": hours,
            "temperature_2m": [20.0 + (h % 8) * 0.5 for h in range(24)],
            "relative_humidity_2m": [70.0 for _ in range(24)],
            "precipitation": [0.0 for _ in range(24)],
            "wind_speed_10m": [8.5 for _ in range(24)],
            "weather_code": [1 for _ in range(24)],
        },
    }


def _start_fake_server(statuses: list[int], payload: dict | str):
    state = {"calls": 0}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            idx = min(state["calls"], len(statuses) - 1)
            code = statuses[idx]
            state["calls"] += 1
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            if code == 200:
                body = payload if isinstance(payload, str) else json.dumps(payload)
                self.wfile.write(body.encode("utf-8"))
            else:
                self.wfile.write(b'{"error": "simulated"}')

        def log_message(self, format, *args):  # noqa: A002
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, state


@pytest.fixture(autouse=True)
def _bypass_proxy_for_localhost(monkeypatch):
    for var in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")


@pytest.fixture(scope="module")
def weather_validator():
    return Draft202012Validator(json.loads(WEATHER_CONTRACT_PATH.read_text(encoding="utf-8")))


def test_cliente_busca_e_valida_schema_com_sucesso(weather_validator, tmp_path):
    server, state = _start_fake_server([200], _sample_open_meteo_payload("2026-03-01"))
    try:
        url = f"http://127.0.0.1:{server.server_port}/v1/archive"
        client = ResilientWeatherClient(sleeper=lambda _: None)
        rows, meta = client.fetch_day("2026-03-01", base_url_override=url)
    finally:
        server.shutdown()

    assert state["calls"] == 1
    assert meta["status"] == "ok"
    assert len(rows) == 24
    for row in rows:
        assert not list(weather_validator.iter_errors(row))

    write_weather_layers(rows, "2026-03-01", lake_local=tmp_path)
    bronze = pq.read_table(tmp_path / "bronze/weather_readings/dt=2026-03-01/part-0000.parquet")
    silver = pq.read_table(tmp_path / "silver/weather_hourly/dt=2026-03-01/part-0000.parquet")
    assert bronze.num_rows == 24 and silver.num_rows == 24


def test_retry_backoff_recupera_de_429_e_500():
    server, state = _start_fake_server([429, 500, 200], _sample_open_meteo_payload("2026-03-01"))
    sleeps: list[float] = []
    try:
        url = f"http://127.0.0.1:{server.server_port}/v1/archive"
        client = ResilientWeatherClient(
            max_retries=3,
            base_backoff_s=0.1,
            rate_limiter=TokenBucketRateLimiter(rate_per_sec=100.0, capacity=10.0),
            sleeper=sleeps.append,
        )
        rows, meta = client.fetch_day("2026-03-01", base_url_override=url)
    finally:
        server.shutdown()

    assert state["calls"] == 3
    assert meta["status"] == "ok"
    assert meta["attempts"] == 3
    assert len(sleeps) == 2
    assert sleeps[1] >= sleeps[0] * 1.2 or sleeps[0] >= 0.1
    assert len(rows) == 24


def test_falha_persistente_degrada_para_unavailable_sem_quebrar(weather_validator):
    server, state = _start_fake_server([500], {})
    try:
        url = f"http://127.0.0.1:{server.server_port}/v1/archive"
        client = ResilientWeatherClient(
            max_retries=2,
            base_backoff_s=0.01,
            rate_limiter=TokenBucketRateLimiter(rate_per_sec=100.0, capacity=10.0),
            sleeper=lambda _: None,
        )
        rows, meta = client.fetch_day("2026-03-01", base_url_override=url)
    finally:
        server.shutdown()

    assert state["calls"] == 3  # 1 tentativa inicial + 2 retries
    assert meta["status"] == "unavailable"
    assert len(rows) == 24
    assert all(r["weather_status"] == "unavailable" and r["error_reason"] for r in rows)
    for row in rows:
        assert not list(weather_validator.iter_errors(row))


def test_resposta_fora_do_schema_cai_em_unavailable(weather_validator):
    server, _ = _start_fake_server([200], {"unexpected": "schema"})
    try:
        url = f"http://127.0.0.1:{server.server_port}/v1/archive"
        client = ResilientWeatherClient(max_retries=1, sleeper=lambda _: None)
        rows, meta = client.fetch_day("2026-03-01", base_url_override=url)
    finally:
        server.shutdown()

    assert meta["status"] == "unavailable"
    assert "hourly" in meta["error"]
    assert all(not list(weather_validator.iter_errors(r)) for r in rows)


def test_modo_falha_simulada(weather_validator):
    client = ResilientWeatherClient()
    rows, meta = client.fetch_day("2026-03-01", simulate_failure=True)
    assert meta["status"] == "unavailable"
    assert len(rows) == 24
    assert all(not list(weather_validator.iter_errors(r)) for r in rows)


def test_token_bucket_limita_taxa_de_chamadas():
    now = [0.0]
    sleeps: list[float] = []

    def fake_clock():
        return now[0]

    def fake_sleep(sec: float):
        sleeps.append(sec)
        now[0] += sec

    limiter = TokenBucketRateLimiter(rate_per_sec=2.0, capacity=2.0, clock=fake_clock, sleeper=fake_sleep)
    assert limiter.acquire() == 0.0
    assert limiter.acquire() == 0.0
    waited = limiter.acquire()  # balde vazio: precisa aguardar 0.5s
    assert waited == pytest.approx(0.5)
    assert sleeps == [pytest.approx(0.5)]
