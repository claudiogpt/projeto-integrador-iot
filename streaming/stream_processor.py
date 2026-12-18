"""Consumidor de streaming da Entrega 3 (Kafka → validação, janelas, alertas e Bronze).

    python streaming/stream_processor.py --engine spark --once
    python streaming/stream_processor.py --engine python --max-messages 200

Garantias:
  * Semântica at-least-once no Kafka + escrita idempotente na Bronze por reading_id.
  * Valida contrato JSON (v1/v2) na entrada; inválidos vão para o tópico
    sensor-readings-dlq e para a quarentena (quarantine/streaming_sensor_readings/).
  * Aplica watermark em event_time e janelas deslizantes por sensor para o detector.
  * Emite alertas em tempo quase real para o tópico sensor-alerts, log estruturado
    e camada Gold (gold/sensor_alerts/dt=YYYY-MM-DD/), além de webhook opcional.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from jsonschema import Draft202012Validator

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from ingest.ingest_bronze import (  # noqa: E402
    ensure_bucket,
    group_by_event_date,
    load_validators,
    s3_client,
    utc_event_date,
    write_partition,
)
from streaming.detector import (  # noqa: E402
    AnomalyDetector,
    load_thresholds_from_mongo,
)

TOPIC_READINGS = "sensor-readings"
TOPIC_ALERTS = "sensor-alerts"
TOPIC_DLQ = "sensor-readings-dlq"
STREAM_QUARANTINE_PREFIX = "quarantine/streaming_sensor_readings"
GOLD_ALERTS_PREFIX = "gold/sensor_alerts"

ALERT_SCHEMA = pa.schema([
    pa.field("schema_version", pa.int32(), nullable=False),
    pa.field("alert_id", pa.string(), nullable=False),
    pa.field("rule", pa.string(), nullable=False),
    pa.field("severity", pa.string(), nullable=False),
    pa.field("reading_id", pa.string(), nullable=True),
    pa.field("line_id", pa.string(), nullable=False),
    pa.field("machine_id", pa.string(), nullable=False),
    pa.field("sensor_id", pa.string(), nullable=False),
    pa.field("sensor_type", pa.string(), nullable=False),
    pa.field("unit", pa.string(), nullable=False),
    pa.field("value", pa.float64(), nullable=False),
    pa.field("event_time", pa.timestamp("ms", tz="UTC"), nullable=False),
    pa.field("detected_at", pa.timestamp("ms", tz="UTC"), nullable=False),
    pa.field("latency_ms", pa.float64(), nullable=False),
    pa.field("window_start", pa.string(), nullable=True),
    pa.field("window_end", pa.string(), nullable=True),
    pa.field("window_size", pa.int32(), nullable=True),
    pa.field("baseline_mean", pa.float64(), nullable=True),
    pa.field("threshold_min", pa.float64(), nullable=True),
    pa.field("threshold_max", pa.float64(), nullable=True),
    pa.field("stddev_in_window", pa.float64(), nullable=True),
    pa.field("slope_in_window", pa.float64(), nullable=True),
    pa.field("message", pa.string(), nullable=False),
])


def validate_raw_message(
    raw_text: str,
    validators: dict[int, Draft202012Validator],
) -> tuple[dict | None, dict | None]:
    """Valida uma mensagem JSON bruta do Kafka contra os contratos v1/v2."""
    text = raw_text.strip()
    if not text:
        return None, {"error": "mensagem vazia", "raw": raw_text}
    try:
        reading = json.loads(text)
    except json.JSONDecodeError as err:
        return None, {"error": f"json inválido: {err}", "raw": raw_text}
    if not isinstance(reading, dict):
        return None, {"error": "mensagem não é objeto JSON", "raw": raw_text}

    version = reading.get("schema_version")
    validator = validators.get(version)
    if validator is None:
        supported = ", ".join(str(v) for v in sorted(validators))
        return None, {
            "error": f"schema_version {version!r} não suportado (conhecidos: {supported})",
            "raw": raw_text,
        }

    errors = sorted(validator.iter_errors(reading), key=str)
    if errors:
        return None, {"error": errors[0].message, "raw": raw_text}
    try:
        utc_event_date(reading)
    except ValueError as err:
        return None, {"error": f"event_time: {err}", "raw": raw_text}
    return reading, None


def build_spark_windowed_stream(df, watermark_delay: str = "2 minutes",
                                window_duration: str = "10 minutes",
                                slide_duration: str = "1 minute"):
    """Aplica watermark em event_time e agregação em janela deslizante no Spark Streaming."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    reading_struct = T.StructType([
        T.StructField("sensor_id", T.StringType(), True),
        T.StructField("machine_id", T.StringType(), True),
        T.StructField("line_id", T.StringType(), True),
        T.StructField("sensor_type", T.StringType(), True),
        T.StructField("value", T.DoubleType(), True),
        T.StructField("event_time", T.StringType(), True),
    ])
    parsed = (
        df.selectExpr("CAST(value AS STRING) AS raw_json")
        .select(F.from_json(F.col("raw_json"), reading_struct).alias("r"))
        .select("r.*")
        .where(F.col("sensor_id").isNotNull() & F.col("event_time").isNotNull())
        .withColumn("event_ts", F.to_timestamp("event_time"))
        .where(F.col("event_ts").isNotNull())
        .withWatermark("event_ts", watermark_delay)
    )
    return (
        parsed.groupBy(
            F.window("event_ts", window_duration, slide_duration),
            "machine_id",
            "sensor_id",
            "sensor_type",
        )
        .agg(
            F.count("*").alias("n_readings"),
            F.avg("value").alias("avg_value"),
            F.stddev_samp("value").alias("stddev_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
        )
    )


def alerts_to_table(alerts: list[dict]) -> pa.Table:
    rows = []
    for item in alerts:
        rows.append({
            **item,
            "event_time": datetime.fromisoformat(item["event_time"]).astimezone(timezone.utc),
            "detected_at": datetime.fromisoformat(item["detected_at"]).astimezone(timezone.utc),
        })
    return pa.Table.from_pylist(rows, schema=ALERT_SCHEMA)


def persist_alerts_local(alerts: list[dict], local_lake: Path, batch_tag: str) -> None:
    by_date: dict[str, list[dict]] = {}
    for alert in alerts:
        dt = datetime.fromisoformat(alert["event_time"]).astimezone(timezone.utc).date().isoformat()
        by_date.setdefault(dt, []).append(alert)
    for dt, items in by_date.items():
        part_dir = local_lake / GOLD_ALERTS_PREFIX / f"dt={dt}"
        part_dir.mkdir(parents=True, exist_ok=True)
        pq.write_table(alerts_to_table(items), part_dir / f"part-{batch_tag}.parquet", compression="snappy")


def persist_alerts_s3(client, bucket: str, alerts: list[dict], batch_tag: str) -> None:
    by_date: dict[str, list[dict]] = {}
    for alert in alerts:
        dt = datetime.fromisoformat(alert["event_time"]).astimezone(timezone.utc).date().isoformat()
        by_date.setdefault(dt, []).append(alert)
    for dt, items in by_date.items():
        key = f"{GOLD_ALERTS_PREFIX}/dt={dt}/part-{batch_tag}.parquet"
        buf = io.BytesIO()
        pq.write_table(alerts_to_table(items), buf, compression="snappy")
        client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def persist_dlq_s3(client, bucket: str, rejected: list[dict], batch_tag: str, ts: datetime) -> str:
    key = f"{STREAM_QUARANTINE_PREFIX}/batch={batch_tag}.jsonl"
    lines = [
        json.dumps({
            "batch_id": batch_tag,
            "error": item["error"],
            "raw": item["raw"],
            "quarantined_at": ts.isoformat(),
        }, ensure_ascii=False)
        for item in rejected
    ]
    client.put_object(Bucket=bucket, Key=key, Body=("\n".join(lines) + "\n").encode("utf-8"))
    return key


def post_webhook(url: str, alert: dict, timeout_s: float = 3.0) -> None:
    """Envia alerta para webhook opcional sem interromper o streaming em falhas."""
    try:
        req = urllib.request.Request(
            url,
            data=json.dumps(alert).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=timeout_s).close()
    except Exception as err:  # pragma: no cover - melhor esforço
        print(f"aviso webhook: falha ao entregar alerta {alert['alert_id']}: {err}", file=sys.stderr)


def process_batch_records(
    raw_messages: list[str],
    validators: dict[int, Draft202012Validator],
    detector: AnomalyDetector,
    batch_tag: str,
    emit_alert: Callable[[dict], None] | None = None,
    emit_dlq: Callable[[dict], None] | None = None,
    write_bronze_fn: Callable[[str, list[dict], str, datetime], None] | None = None,
    write_alerts_fn: Callable[[list[dict], str], None] | None = None,
    write_quarantine_fn: Callable[[list[dict], str, datetime], None] | None = None,
) -> dict[str, int]:
    """Processa um micro-lote de mensagens brutas (função pura testável sem Docker)."""
    now = datetime.now(timezone.utc).replace(microsecond=0)
    valid: list[dict] = []
    rejected: list[dict] = []

    for raw in raw_messages:
        reading, err = validate_raw_message(raw, validators)
        if err is not None:
            rejected.append(err)
            if emit_dlq is not None:
                emit_dlq({
                    "batch_id": batch_tag,
                    "error": err["error"],
                    "raw": err["raw"],
                    "quarantined_at": now.isoformat(),
                })
        elif reading is not None:
            valid.append(reading)

    # Ordena cronologicamente dentro do micro-lote para manter janelas coerentes.
    valid.sort(key=lambda item: item["event_time"])

    alerts: list[dict] = []
    for reading in valid:
        alert = detector.process(reading, detected_at=now)
        if alert is not None:
            alerts.append(alert)
            if emit_alert is not None:
                emit_alert(alert)

    if valid and write_bronze_fn is not None:
        for dt, partition in sorted(group_by_event_date(valid).items()):
            write_bronze_fn(dt, partition, batch_tag, now)

    if alerts and write_alerts_fn is not None:
        write_alerts_fn(alerts, batch_tag)

    if rejected and write_quarantine_fn is not None:
        write_quarantine_fn(rejected, batch_tag, now)

    return {
        "received": len(raw_messages),
        "valid": len(valid),
        "rejected": len(rejected),
        "alerts": len(alerts),
        "late_dropped": detector.late_dropped_count,
    }


def _batch_hash(messages: list[str], batch_id: int | str) -> str:
    digest = hashlib.sha256("\n".join(messages).encode("utf-8")).hexdigest()[:12]
    return f"stream-{batch_id}-{digest}"


def _make_io_callbacks(producer, s3, bucket: str, topic_alerts: str, topic_dlq: str, webhook_url: str | None):
    def emit_alert(alert: dict) -> None:
        print(f"ALERTA [{alert['rule']}/{alert['severity']}] {alert['sensor_id']}: "
              f"{alert['message']} (latência={alert['latency_ms']:.1f}ms)", flush=True)
        if producer is not None:
            producer.produce(
                topic_alerts,
                key=alert["machine_id"].encode("utf-8"),
                value=json.dumps(alert).encode("utf-8"),
            )
        if webhook_url:
            post_webhook(webhook_url, alert)

    def emit_dlq(item: dict) -> None:
        if producer is not None:
            producer.produce(topic_dlq, key=b"dlq", value=json.dumps(item).encode("utf-8"))

    def write_bronze(dt: str, partition: list[dict], batch_tag: str, ts: datetime) -> None:
        write_partition(s3, bucket, dt, partition, source_file="kafka:sensor-readings",
                        batch_id=batch_tag, ingested_at=ts)

    def write_alerts(alerts: list[dict], batch_tag: str) -> None:
        persist_alerts_s3(s3, bucket, alerts, batch_tag)

    def write_quarantine(rejected: list[dict], batch_tag: str, ts: datetime) -> None:
        persist_dlq_s3(s3, bucket, rejected, batch_tag, ts)

    return emit_alert, emit_dlq, write_bronze, write_alerts, write_quarantine


def _refresh_thresholds_if_empty(detector: AnomalyDetector) -> None:
    if detector.thresholds:
        return
    fresh = load_thresholds_from_mongo()
    if fresh:
        detector.thresholds = fresh
        print(f"catálogo carregado no streaming: {len(fresh)} sensores ativos", flush=True)


def run_spark_stream(args: argparse.Namespace) -> None:
    from confluent_kafka import Producer
    from pyspark.sql import SparkSession

    validators = load_validators()
    thresholds = load_thresholds_from_mongo()
    if not thresholds:
        print("aviso: catálogo vazio na subida; aguardando seed_catalog...", flush=True)
    detector = AnomalyDetector(
        thresholds,
        window_size=args.window_size,
        watermark_seconds=args.watermark_seconds,
    )
    s3 = s3_client()
    bucket = os.environ["S3_BUCKET"]
    ensure_bucket(s3, bucket)
    producer = Producer({"bootstrap.servers": args.bootstrap_servers, "acks": "all"})
    callbacks = _make_io_callbacks(
        producer, s3, bucket, args.topic_alerts, args.topic_dlq, args.webhook_url
    )

    builder = (
        SparkSession.builder.appName("acmetech-streaming")
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "768m"))
    )
    if not os.environ.get("SPARK_KAFKA_JARS_BAKED"):
        builder = builder.config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1",
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic_readings)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr("CAST(value AS STRING) AS raw_json")
    )

    def handle_batch(batch_df, batch_id: int) -> None:
        raw_messages = [row.raw_json for row in batch_df.collect() if row.raw_json is not None]
        if not raw_messages:
            return
        _refresh_thresholds_if_empty(detector)
        tag = _batch_hash(raw_messages, batch_id)
        stats = process_batch_records(raw_messages, validators, detector, tag, *callbacks)
        producer.flush(5.0)
        print(f"lote {tag}: {stats}", flush=True)

    query = (
        stream.writeStream.foreachBatch(handle_batch)
        .option("checkpointLocation", args.checkpoint_dir)
        .trigger(availableNow=True) if args.once else
        stream.writeStream.foreachBatch(handle_batch)
        .option("checkpointLocation", args.checkpoint_dir)
        .trigger(processingTime=f"{args.trigger_seconds} seconds")
    )
    running = query.start()
    running.awaitTermination()
    spark.stop()


def run_python_stream(args: argparse.Namespace) -> None:
    """Consumidor direto via confluent-kafka (leve, ideal para smoke tests)."""
    from confluent_kafka import Consumer, Producer

    validators = load_validators()
    thresholds = load_thresholds_from_mongo()
    if not thresholds:
        print("aviso: catálogo vazio na subida; aguardando seed_catalog...", flush=True)
    detector = AnomalyDetector(
        thresholds,
        window_size=args.window_size,
        watermark_seconds=args.watermark_seconds,
    )
    s3 = s3_client()
    bucket = os.environ["S3_BUCKET"]
    ensure_bucket(s3, bucket)
    producer = Producer({"bootstrap.servers": args.bootstrap_servers, "acks": "all"})
    callbacks = _make_io_callbacks(
        producer, s3, bucket, args.topic_alerts, args.topic_dlq, args.webhook_url
    )

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap_servers,
        "group.id": args.group_id,
        "auto.offset.reset": args.starting_offsets,
        "enable.auto.commit": False,
    })
    consumer.subscribe([args.topic_readings])

    total = 0
    batch_num = 0
    idle_polls = 0
    try:
        while True:
            msgs = consumer.consume(num_messages=args.batch_size, timeout=1.0)
            if not msgs:
                idle_polls += 1
                if args.once and idle_polls >= 3:
                    break
                continue
            idle_polls = 0
            raws = [m.value().decode("utf-8", errors="replace") for m in msgs if m.error() is None and m.value()]
            if raws:
                _refresh_thresholds_if_empty(detector)
                batch_num += 1
                tag = _batch_hash(raws, batch_num)
                stats = process_batch_records(raws, validators, detector, tag, *callbacks)
                producer.flush(5.0)
                consumer.commit(asynchronous=False)
                print(f"lote {tag}: {stats}", flush=True)
                total += len(raws)
            if args.max_messages and total >= args.max_messages:
                break
    finally:
        consumer.close()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--engine", choices=["spark", "python"], default="spark")
    parser.add_argument("--bootstrap-servers",
                        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic-readings", default=os.environ.get("KAFKA_TOPIC_READINGS", TOPIC_READINGS))
    parser.add_argument("--topic-alerts", default=os.environ.get("KAFKA_TOPIC_ALERTS", TOPIC_ALERTS))
    parser.add_argument("--topic-dlq", default=os.environ.get("KAFKA_TOPIC_DLQ", TOPIC_DLQ))
    parser.add_argument("--group-id", default="acmetech-stream-processor")
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--checkpoint-dir", default="/tmp/acmetech-checkpoints/stream")
    parser.add_argument("--window-size", type=int, default=12)
    parser.add_argument("--watermark-seconds", type=float, default=120.0)
    parser.add_argument("--trigger-seconds", type=int, default=3)
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--once", action="store_true", help="processa o backlog disponível e encerra")
    parser.add_argument("--webhook-url", default=os.environ.get("ALERT_WEBHOOK_URL", "").strip() or None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    load_dotenv()
    args = parse_args(argv)
    if args.engine == "spark":
        run_spark_stream(args)
    else:
        run_python_stream(args)


if __name__ == "__main__":
    main(sys.argv[1:])
