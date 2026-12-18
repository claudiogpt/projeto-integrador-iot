"""Peças compartilhadas pelos jobs Spark da Entrega 2.

  * build_spark(): SparkSession já configurada para o object storage S3
    (SeaweedFS) via s3a, ou para o disco local nos testes;
  * lake_path(): monta caminhos do lakehouse a partir de uma raiz
    (s3a://lakehouse ou um diretório local);
  * catalog_dataframe(): achata o catálogo do MongoDB (um documento por
    máquina, sensores embutidos) em uma linha por sensor, pronta para join.

Os jobs não dependem do Airflow: rodam igualmente pela linha de comando,
pelo DAG ou pelos testes.
"""

from __future__ import annotations

import os
import sys
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

BRONZE_TABLE = "bronze/sensor_readings"
SILVER_TABLE = "silver/sensor_readings"
SILVER_REJECTS = "quarantine/silver_sensor_readings"
WEATHER_BRONZE_TABLE = "bronze/weather_readings"
WEATHER_SILVER_TABLE = "silver/weather_hourly"
GOLD_SENSOR_HOURLY = "gold/sensor_hourly"
GOLD_MACHINE_DAILY = "gold/machine_daily"
GOLD_DATA_QUALITY = "gold/data_quality_daily"
GOLD_LINE_HOURLY = "gold/line_hourly"
GOLD_LINE_DAILY = "gold/line_daily"
GOLD_WEATHER_CORRELATION = "gold/weather_correlation_hourly"
GOLD_ALERTS = "gold/sensor_alerts"
GOLD_QUALITY_RUNS = "gold/data_quality_runs"

# Uma linha por sensor do catálogo. Esquema explícito, como na Bronze.
CATALOG_SCHEMA = T.StructType([
    T.StructField("sensor_id", T.StringType(), False),
    T.StructField("cat_machine_id", T.StringType(), False),
    T.StructField("cat_line_id", T.StringType(), False),
    T.StructField("line_name", T.StringType(), True),
    T.StructField("machine_model", T.StringType(), True),
    T.StructField("cat_sensor_type", T.StringType(), False),
    T.StructField("cat_unit", T.StringType(), False),
    T.StructField("sampling_interval_s", T.DoubleType(), True),
    T.StructField("normal_min", T.DoubleType(), True),
    T.StructField("normal_max", T.DoubleType(), True),
    T.StructField("alert_min", T.DoubleType(), True),
    T.StructField("alert_max", T.DoubleType(), True),
    T.StructField("sensor_status", T.StringType(), True),
])


def lake_path(root: str, table: str) -> str:
    return f"{root.rstrip('/')}/{table}"


def default_lake_root() -> str:
    return f"s3a://{os.environ.get('S3_BUCKET', 'lakehouse')}"


def build_spark(app_name: str, lake_root: str) -> SparkSession:
    """SparkSession local. Se a raiz for s3a://, configura o conector S3A.

    Os JARs do hadoop-aws vêm embutidos na imagem do Airflow (airflow/Dockerfile).
    Fora dela, spark.jars.packages baixa as mesmas versões do Maven Central.
    """
    # Os workers Python usam o mesmo interpretador do driver (evita o erro
    # PYTHON_VERSION_MISMATCH quando o python3 do sistema é de outra versão).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        # Sobrescreve SÓ as partições presentes no DataFrame escrito: é o que
        # torna os jobs idempotentes sem apagar os outros dias (ADR-0005).
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
    )
    if lake_root.startswith("s3a://"):
        if not os.environ.get("SPARK_JARS_BAKED"):
            builder = builder.config(
                "spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.4.1,software.amazon.awssdk:bundle:2.24.6",
            )
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
            .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            # SeaweedFS não implementa os checksums novos do SDK AWS v2.
            .config("spark.hadoop.fs.s3a.checksum.validation", "false")
            .config("spark.hadoop.fs.s3a.create.checksum.algorithm", "")
            .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def catalog_rows(machines: Iterable[dict]) -> list[dict]:
    """Documento-por-máquina → uma linha por sensor (formato do CATALOG_SCHEMA)."""
    rows = []
    for machine in machines:
        for sensor in machine.get("sensors", []):
            normal = sensor.get("normal_range") or {}
            alert = sensor.get("alert_threshold") or {}
            rows.append({
                "sensor_id": sensor["sensor_id"],
                "cat_machine_id": machine["_id"],
                "cat_line_id": machine["line_id"],
                "line_name": (machine.get("line") or {}).get("name"),
                "machine_model": machine.get("model"),
                "cat_sensor_type": sensor["sensor_type"],
                "cat_unit": sensor["unit"],
                "sampling_interval_s": _float(sensor.get("sampling_interval_s")),
                "normal_min": _float(normal.get("min")),
                "normal_max": _float(normal.get("max")),
                "alert_min": _float(alert.get("min")),
                "alert_max": _float(alert.get("max")),
                "sensor_status": sensor.get("status"),
            })
    return rows


def _float(value) -> float | None:
    return None if value is None else float(value)


def catalog_dataframe(spark: SparkSession, machines: Iterable[dict] | None = None) -> DataFrame:
    """Catálogo como DataFrame. Sem `machines`, lê do MongoDB (MONGO_URI).

    O catálogo é pequeno (dezenas de sensores): ler pelo pymongo e fazer
    broadcast é mais simples e mais rápido do que o conector Mongo-Spark.
    """
    if machines is None:
        from pymongo import MongoClient

        client = MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=10_000)
        database = client[os.environ.get("MONGO_DB", "acmetech")]
        machines = list(database.machines.find({}))
        client.close()
    return spark.createDataFrame(catalog_rows(machines), schema=CATALOG_SCHEMA)


def parse_dates(text: str | None) -> list[str] | None:
    """'2026-03-01,2026-03-02' → lista; vazio/None → None (= todas as datas)."""
    if not text:
        return None
    return [item.strip() for item in text.split(",") if item.strip()]
