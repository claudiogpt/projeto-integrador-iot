"""Cliente resiliente para a API Open-Meteo (clima da planta AcmeTech BH).

    python integrations/weather_client.py --date 2026-03-01 [--simulate-failure]

Garantias:
  * Rate limiting do lado do cliente via Token Bucket (evita rajadas / 429).
  * Retry com backoff exponencial + jitter e limite de tentativas (429/5xx/rede).
  * Validação explícita contra contracts/weather_reading.v1.schema.json.
  * Falha da API NÃO derruba o pipeline: grava registro com
    weather_status="unavailable" e error_reason preenchido.
  * Escrita idempotente na Bronze e Silver de clima por partição dt=YYYY-MM-DD.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable

import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from jsonschema import Draft202012Validator

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from ingest.ingest_bronze import ensure_bucket, s3_client  # noqa: E402

CONTRACTS_DIR = Path(__file__).resolve().parent.parent / "contracts"
WEATHER_CONTRACT_PATH = CONTRACTS_DIR / "weather_reading.v1.schema.json"
WEATHER_BRONZE_PREFIX = "bronze/weather_readings"
WEATHER_SILVER_PREFIX = "silver/weather_hourly"

# Coordenadas da planta "AcmeTech BH" (Belo Horizonte)
DEFAULT_PLANT = "AcmeTech BH"
DEFAULT_LAT = -19.92
DEFAULT_LON = -43.94
ARCHIVE_BASE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_BASE_URL = "https://api.open-meteo.com/v1/forecast"

WEATHER_SCHEMA = pa.schema([
    pa.field("schema_version", pa.int32(), nullable=False),
    pa.field("plant", pa.string(), nullable=False),
    pa.field("latitude", pa.float64(), nullable=False),
    pa.field("longitude", pa.float64(), nullable=False),
    pa.field("observed_hour", pa.timestamp("ms", tz="UTC"), nullable=False),
    pa.field("weather_status", pa.string(), nullable=False),
    pa.field("temperature_c", pa.float64(), nullable=True),
    pa.field("relative_humidity_pct", pa.float64(), nullable=True),
    pa.field("precipitation_mm", pa.float64(), nullable=True),
    pa.field("wind_speed_kmh", pa.float64(), nullable=True),
    pa.field("weather_code", pa.int32(), nullable=True),
    pa.field("source_url", pa.string(), nullable=True),
    pa.field("error_reason", pa.string(), nullable=True),
    pa.field("fetched_at", pa.timestamp("ms", tz="UTC"), nullable=False),
])


class WeatherAPIError(RuntimeError):
    """Erro recuperável ou definitivo ao consultar a API externa de clima."""

    def __init__(self, message: str, status_code: int | None = None, retryable: bool = True):
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


class TokenBucketRateLimiter:
    """Limitador de taxa por Token Bucket thread-safe."""

    def __init__(
        self,
        rate_per_sec: float = 2.0,
        capacity: float = 4.0,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if rate_per_sec <= 0 or capacity <= 0:
            raise ValueError("rate_per_sec e capacity devem ser positivos")
        self.rate = float(rate_per_sec)
        self.capacity = float(capacity)
        self._tokens = float(capacity)
        self._clock = clock
        self._sleeper = sleeper
        self._last = clock()
        self._lock = threading.Lock()

    def acquire(self, tokens: float = 1.0) -> float:
        """Consome `tokens` do balde; retorna o tempo total dormido (s)."""
        slept = 0.0
        while True:
            with self._lock:
                now = self._clock()
                elapsed = max(0.0, now - self._last)
                self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
                self._last = now
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return slept
                wait_s = (tokens - self._tokens) / self.rate
            self._sleeper(wait_s)
            slept += wait_s


def load_weather_validator() -> Draft202012Validator:
    schema = json.loads(WEATHER_CONTRACT_PATH.read_text(encoding="utf-8"))
    return Draft202012Validator(schema)


def select_base_url(target_date: str, override_url: str | None = None) -> str:
    """Escolhe endpoint de histórico (datas passadas) ou forecast (hoje/futuro)."""
    if override_url:
        return override_url
    env_url = os.environ.get("WEATHER_API_BASE_URL", "").strip()
    if env_url:
        return env_url
    parsed = date.fromisoformat(target_date)
    today_utc = datetime.now(timezone.utc).date()
    return ARCHIVE_BASE_URL if parsed < today_utc else FORECAST_BASE_URL


def build_request_url(base_url: str, target_date: str, lat: float, lon: float) -> str:
    params = urllib.parse.urlencode({
        "latitude": lat,
        "longitude": lon,
        "start_date": target_date,
        "end_date": target_date,
        "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,weather_code",
        "timezone": "UTC",
    })
    sep = "&" if "?" in base_url else "?"
    return f"{base_url}{sep}{params}"


def http_get_json(url: str, timeout_s: float = 10.0) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "AcmeTech-IoT-Lakehouse/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            status = getattr(resp, "status", 200)
            body = resp.read().decode("utf-8")
            if status >= 500 or status == 429:
                raise WeatherAPIError(f"HTTP {status}", status_code=status, retryable=True)
            if status >= 400:
                raise WeatherAPIError(f"HTTP {status}", status_code=status, retryable=False)
            return json.loads(body)
    except urllib.error.HTTPError as err:
        retryable = err.code == 429 or err.code >= 500
        raise WeatherAPIError(f"HTTP {err.code}: {err.reason}", status_code=err.code, retryable=retryable) from err
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as err:
        raise WeatherAPIError(f"Falha de comunicação/JSON: {err}", retryable=True) from err


def parse_open_meteo_payload(
    payload: dict,
    plant: str,
    lat: float,
    lon: float,
    source_url: str,
    fetched_at: datetime,
    validator: Draft202012Validator,
) -> list[dict]:
    """Extrai e valida leituras horárias da resposta Open-Meteo."""
    hourly = payload.get("hourly")
    if not isinstance(hourly, dict):
        raise WeatherAPIError("Resposta sem bloco 'hourly'", retryable=False)

    times = hourly.get("time") or []
    temps = hourly.get("temperature_2m") or []
    hums = hourly.get("relative_humidity_2m") or []
    precs = hourly.get("precipitation") or []
    winds = hourly.get("wind_speed_10m") or []
    codes = hourly.get("weather_code") or []

    if not times or not (len(times) == len(temps) == len(hums) == len(precs) == len(winds) == len(codes)):
        raise WeatherAPIError("Arrays horários ausentes ou com tamanhos divergentes", retryable=False)

    fetched_iso = fetched_at.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    rows: list[dict] = []
    for idx, ts_str in enumerate(times):
        dt = datetime.fromisoformat(str(ts_str))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        observed_iso = dt.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        row = {
            "schema_version": 1,
            "plant": plant,
            "latitude": float(lat),
            "longitude": float(lon),
            "observed_hour": observed_iso,
            "weather_status": "ok",
            "temperature_c": None if temps[idx] is None else float(temps[idx]),
            "relative_humidity_pct": None if hums[idx] is None else float(hums[idx]),
            "precipitation_mm": None if precs[idx] is None else float(precs[idx]),
            "wind_speed_kmh": None if winds[idx] is None else float(winds[idx]),
            "weather_code": None if codes[idx] is None else int(codes[idx]),
            "source_url": source_url,
            "error_reason": None,
            "fetched_at": fetched_iso,
        }
        errors = sorted(validator.iter_errors(row), key=str)
        if errors:
            raise WeatherAPIError(f"Violação de schema: {errors[0].message}", retryable=False)
        rows.append(row)
    return rows


def unavailable_rows(
    target_date: str,
    plant: str,
    lat: float,
    lon: float,
    reason: str,
    fetched_at: datetime,
    source_url: str | None = None,
) -> list[dict]:
    """Gera 24 registros horários marcados como unavailable (degradação graciosa)."""
    fetched_iso = fetched_at.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    base_day = date.fromisoformat(target_date)
    rows: list[dict] = []
    for hour in range(24):
        obs = datetime(base_day.year, base_day.month, base_day.day, hour, 0, tzinfo=timezone.utc)
        rows.append({
            "schema_version": 1,
            "plant": plant,
            "latitude": float(lat),
            "longitude": float(lon),
            "observed_hour": obs.isoformat(timespec="seconds").replace("+00:00", "Z"),
            "weather_status": "unavailable",
            "temperature_c": None,
            "relative_humidity_pct": None,
            "precipitation_mm": None,
            "wind_speed_kmh": None,
            "weather_code": None,
            "source_url": source_url,
            "error_reason": reason[:300],
            "fetched_at": fetched_iso,
        })
    return rows


class ResilientWeatherClient:
    """Cliente Open-Meteo com rate limit, backoff exponencial + jitter e fallback."""

    def __init__(
        self,
        max_retries: int = 3,
        base_backoff_s: float = 0.5,
        max_backoff_s: float = 8.0,
        timeout_s: float = 10.0,
        rate_limiter: TokenBucketRateLimiter | None = None,
        fetcher: Callable[[str, float], dict] = http_get_json,
        sleeper: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
    ) -> None:
        self.max_retries = max_retries
        self.base_backoff_s = base_backoff_s
        self.max_backoff_s = max_backoff_s
        self.timeout_s = timeout_s
        self.rate_limiter = rate_limiter or TokenBucketRateLimiter()
        self.fetcher = fetcher
        self.sleeper = sleeper
        self.rng = rng or random.Random()
        self.validator = load_weather_validator()

    def fetch_day(
        self,
        target_date: str,
        plant: str = DEFAULT_PLANT,
        lat: float = DEFAULT_LAT,
        lon: float = DEFAULT_LON,
        base_url_override: str | None = None,
        simulate_failure: bool = False,
    ) -> tuple[list[dict], dict]:
        """Busca dados horários para `target_date`. Nunca levanta exceção por falha de rede/API."""
        fetched_at = datetime.now(timezone.utc).replace(microsecond=0)
        if simulate_failure:
            base_url = "http://invalid-weather-host.local/v1/archive"
        else:
            base_url = select_base_url(target_date, base_url_override)
        url = build_request_url(base_url, target_date, lat, lon)

        if simulate_failure:
            reason = "Falha simulada da API externa (--simulate-failure)"
            rows = unavailable_rows(target_date, plant, lat, lon, reason, fetched_at, url)
            return rows, {"status": "unavailable", "attempts": 1, "error": reason, "url": url}

        last_error = "erro desconhecido"
        attempts = 0
        for attempt in range(self.max_retries + 1):
            attempts = attempt + 1
            self.rate_limiter.acquire(1.0)
            try:
                payload = self.fetcher(url, self.timeout_s)
                rows = parse_open_meteo_payload(
                    payload, plant, lat, lon, url, fetched_at, self.validator
                )
                return rows, {"status": "ok", "attempts": attempts, "rows": len(rows), "url": url}
            except WeatherAPIError as err:
                last_error = str(err)
                if not err.retryable or attempt >= self.max_retries:
                    break
                delay = min(self.max_backoff_s, self.base_backoff_s * (2 ** attempt))
                jitter = self.rng.uniform(0.0, delay * 0.5)
                self.sleeper(delay + jitter)
            except Exception as err:  # pragma: no cover - defensivo
                last_error = f"{type(err).__name__}: {err}"
                if attempt >= self.max_retries:
                    break
                delay = min(self.max_backoff_s, self.base_backoff_s * (2 ** attempt))
                self.sleeper(delay)

        rows = unavailable_rows(target_date, plant, lat, lon, last_error, fetched_at, url)
        return rows, {"status": "unavailable", "attempts": attempts, "error": last_error, "url": url}


def to_weather_table(rows: list[dict]) -> pa.Table:
    converted = []
    for row in rows:
        converted.append({
            **row,
            "observed_hour": datetime.fromisoformat(row["observed_hour"]).astimezone(timezone.utc),
            "fetched_at": datetime.fromisoformat(row["fetched_at"]).astimezone(timezone.utc),
        })
    return pa.Table.from_pylist(converted, schema=WEATHER_SCHEMA)


def write_weather_layers(rows: list[dict], target_date: str, lake_local: Path | None = None) -> None:
    """Grava Bronze e Silver de clima (partição dt=YYYY-MM-DD, sobrescrita idempotente)."""
    table = to_weather_table(rows)
    if lake_local is not None:
        for prefix in (WEATHER_BRONZE_PREFIX, WEATHER_SILVER_PREFIX):
            part_dir = lake_local / prefix / f"dt={target_date}"
            part_dir.mkdir(parents=True, exist_ok=True)
            pq.write_table(table, part_dir / "part-0000.parquet", compression="snappy")
        return

    client = s3_client()
    bucket = os.environ["S3_BUCKET"]
    ensure_bucket(client, bucket)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    payload_bytes = buf.getvalue()
    for prefix in (WEATHER_BRONZE_PREFIX, WEATHER_SILVER_PREFIX):
        key = f"{prefix}/dt={target_date}/part-0000.parquet"
        client.put_object(Bucket=bucket, Key=key, Body=payload_bytes)


def main(argv: list[str] | None = None) -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", required=True, help="data alvo (YYYY-MM-DD)")
    parser.add_argument("--plant", default=DEFAULT_PLANT)
    parser.add_argument("--lat", type=float, default=DEFAULT_LAT)
    parser.add_argument("--lon", type=float, default=DEFAULT_LON)
    parser.add_argument("--base-url", default=None, help="sobrescreve URL da API (teste/falha)")
    parser.add_argument("--simulate-failure", action="store_true",
                        help="força modo unavailable para demonstrar degradação graciosa")
    parser.add_argument("--local-lake", default=None, help="diretório local em vez de S3")
    args = parser.parse_args(argv)

    client = ResilientWeatherClient()
    rows, meta = client.fetch_day(
        target_date=args.date,
        plant=args.plant,
        lat=args.lat,
        lon=args.lon,
        base_url_override=args.base_url,
        simulate_failure=args.simulate_failure,
    )
    lake_local = Path(args.local_lake) if args.local_lake else None
    write_weather_layers(rows, args.date, lake_local=lake_local)
    print(
        f"clima dt={args.date}: status={meta['status']} tentativas={meta['attempts']} "
        f"linhas={len(rows)}" + (f" motivo={meta['error']}" if meta.get("error") else "")
    )


if __name__ == "__main__":
    main()
