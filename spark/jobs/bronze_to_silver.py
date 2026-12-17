"""Bronze → Silver: limpeza, deduplicação, conformidade com o catálogo e enriquecimento.

    python spark/jobs/bronze_to_silver.py [--dates 2026-03-01,2026-03-02] [--lake s3a://lakehouse]

O que acontece com cada leitura da Bronze:

  1. Deduplicação por reading_id, mantendo a ingestão mais antiga. A Bronze já
     deduplica dentro de cada partição; aqui garantimos também entre partições
     (uma leitura reenviada com event_time corrigido cairia em outro dt).
  2. Padronização de unidades: a unidade é normalizada (caixa, espaços e
     grafias como "°C", "mm/s", "kW") e o valor é CONVERTIDO para a unidade
     canônica do sensor no catálogo (ex.: fahrenheit → celsius, psi → bar,
     W → kW). O valor e a unidade originais ficam em raw_value/raw_unit.
  3. Conformidade com o catálogo NoSQL (join por sensor_id, em broadcast).
     Motivos de reprovação, nesta ordem:
       unknown_sensor     sensor não cadastrado
       catalog_mismatch   machine_id/line_id/sensor_type divergem do catálogo
       null_value         valor ausente
       invalid_value      NaN ou infinito
       unit_mismatch      unidade sem conversão conhecida para a do catálogo
       inactive_sensor    sensor marcado como faulty/removed no catálogo
     Linhas reprovadas NÃO entram na Silver: vão para
     quarantine/silver_sensor_readings/, com o motivo.
  4. Enriquecimento: nome da linha, modelo da máquina, faixa normal e limiares
     de alerta; flags out_of_normal_range e alert_breach; event_hour.
     Valor fora da faixa NÃO é descartado: é exatamente o que o detector de
     anomalias precisa ver. Ele é sinalizado, e a Gold conta as ocorrências.

Idempotência: escrita com partitionOverwriteMode=dynamic. Reprocessar um dia
substitui só a partição daquele dia, sem duplicar e sem tocar nos outros
(ADR-0005).
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from spark.common import (  # noqa: E402
    BRONZE_TABLE,
    SILVER_REJECTS,
    SILVER_TABLE,
    build_spark,
    catalog_dataframe,
    default_lake_root,
    lake_path,
    parse_dates,
)

# Unidades canônicas = as do catálogo (e do contrato v2). Conversões lineares:
# valor_canônico = valor × fator + deslocamento.
UNIT_CONVERSIONS: dict[tuple[str, str], tuple[float, float]] = {
    ("fahrenheit", "celsius"): (5.0 / 9.0, -32.0 * 5.0 / 9.0),
    ("kelvin", "celsius"): (1.0, -273.15),
    ("psi", "bar"): (0.0689475729, 0.0),
    ("kpa", "bar"): (0.01, 0.0),
    ("mbar", "bar"): (0.001, 0.0),
    ("in_s", "mm_s"): (25.4, 0.0),
    ("w", "kw"): (0.001, 0.0),
}

# Grafias equivalentes → nome canônico da unidade.
UNIT_ALIASES = {
    "°c": "celsius", "c": "celsius", "degc": "celsius",
    "°f": "fahrenheit", "f": "fahrenheit", "degf": "fahrenheit",
    "k": "kelvin",
    "mm/s": "mm_s", "mms": "mm_s", "in/s": "in_s",
    "kw": "kw", "watt": "w", "watts": "w",
}

SILVER_COLUMNS = [
    "reading_id", "schema_version",
    "line_id", "line_name", "machine_id", "machine_model",
    "sensor_id", "sensor_type", "unit", "value", "raw_value", "raw_unit", "unit_converted",
    "event_time", "event_hour",
    "sampling_interval_s", "normal_min", "normal_max", "alert_min", "alert_max",
    "out_of_normal_range", "alert_breach",
    # gabarito do simulador: preservado para AVALIAR o detector (Entrega 3),
    # nunca para detectar.
    "injected_anomaly", "anomaly_type",
    # linhagem
    "batch_id", "source_file", "ingested_at", "processed_at",
    "dt",
]


def read_bronze(spark: SparkSession, lake_root: str) -> DataFrame:
    return spark.read.parquet(lake_path(lake_root, BRONZE_TABLE))


def deduplicate(bronze: DataFrame) -> DataFrame:
    """Uma linha por reading_id: a de ingestão mais antiga.

    Desempate determinístico (event_time, batch_id): reprocessar sempre escolhe
    a mesma cópia, então a mesma leitura nunca muda de partição entre execuções.
    """
    first = Window.partitionBy("reading_id").orderBy(
        F.col("ingested_at").asc(), F.col("event_time").asc(), F.col("batch_id").asc())
    return (bronze.withColumn("_rank", F.row_number().over(first))
            .where(F.col("_rank") == 1).drop("_rank"))


def normalize_unit(column):
    """Caixa, espaços e grafias alternativas → nome canônico da unidade."""
    cleaned = F.lower(F.trim(column))
    aliases = F.create_map(*[F.lit(x) for pair in UNIT_ALIASES.items() for x in pair])
    return F.coalesce(F.element_at(aliases, cleaned), cleaned)


def standardize_units(readings: DataFrame) -> DataFrame:
    """Converte `value` para a unidade do catálogo (`cat_unit`).

    Espera as colunas do join com o catálogo. Leituras sem conversão conhecida
    ficam com `_convertible = false` e são reprovadas como unit_mismatch.
    """
    unit = normalize_unit(F.col("unit"))
    key = F.concat_ws(">", unit, F.col("cat_unit"))
    factors = F.create_map(*[x for (src, dst), (factor, _) in UNIT_CONVERSIONS.items()
                             for x in (F.lit(f"{src}>{dst}"), F.lit(factor))])
    offsets = F.create_map(*[x for (src, dst), (_, offset) in UNIT_CONVERSIONS.items()
                             for x in (F.lit(f"{src}>{dst}"), F.lit(offset))])
    same = unit == F.col("cat_unit")
    factor = F.when(same, F.lit(1.0)).otherwise(F.element_at(factors, key))
    offset = F.when(same, F.lit(0.0)).otherwise(F.element_at(offsets, key))
    return (
        readings
        .withColumn("raw_value", F.col("value"))
        .withColumn("raw_unit", F.col("unit"))
        .withColumn("_convertible", factor.isNotNull())
        .withColumn("unit_converted", F.col("_convertible") & ~same)
        .withColumn("value", F.when(F.col("_convertible"), F.col("value") * factor + offset)
                    .otherwise(F.col("value")))
        .withColumn("unit", F.when(F.col("_convertible"), F.col("cat_unit")).otherwise(F.col("unit")))
    )


def conform(readings: DataFrame, catalog: DataFrame) -> DataFrame:
    """Join com o catálogo, padronização de unidades e motivo de reprovação (dq_issue)."""
    joined = standardize_units(readings.join(F.broadcast(catalog), on="sensor_id", how="left"))
    value = F.col("raw_value")
    issue = (
        F.when(F.col("cat_machine_id").isNull(), F.lit("unknown_sensor"))
        .when((F.col("machine_id") != F.col("cat_machine_id"))
              | (F.col("line_id") != F.col("cat_line_id"))
              | (F.col("sensor_type") != F.col("cat_sensor_type")), F.lit("catalog_mismatch"))
        .when(value.isNull(), F.lit("null_value"))
        .when(F.isnan(value) | (F.abs(value) == float("inf")), F.lit("invalid_value"))
        .when(~F.col("_convertible"), F.lit("unit_mismatch"))
        .when(F.coalesce(F.col("sensor_status"), F.lit("active")) != "active", F.lit("inactive_sensor"))
    )
    return joined.withColumn("dq_issue", issue).drop("_convertible")


def enrich(conformed: DataFrame) -> DataFrame:
    value = F.col("value")
    return (
        conformed
        .withColumn("event_time", F.col("event_time").cast("timestamp"))
        .withColumn("event_hour", F.date_trunc("hour", F.col("event_time")))
        .withColumn("dt", F.to_date(F.col("event_time")))
        .withColumn("out_of_normal_range",
                    (value < F.col("normal_min")) | (value > F.col("normal_max")))
        .withColumn("alert_breach",
                    (value < F.col("alert_min")) | (value > F.col("alert_max")))
        .withColumn("processed_at", F.current_timestamp())
    )


def transform(bronze: DataFrame, catalog: DataFrame,
              dates: list[str] | None = None) -> tuple[DataFrame, DataFrame]:
    """Devolve (silver, rejeitados). Função pura: testada sem object storage.

    A deduplicação olha a Bronze INTEIRA e só depois filtra as datas pedidas:
    se olhasse só as datas pedidas, reprocessar um dia traria de volta uma
    leitura cuja cópia vencedora está em outra partição.
    """
    unique = deduplicate(bronze)
    if dates:
        unique = unique.where(F.col("dt").cast("string").isin(dates))
    conformed = enrich(conform(unique, catalog))
    silver = conformed.where(F.col("dq_issue").isNull()).select(*SILVER_COLUMNS)
    rejects = conformed.where(F.col("dq_issue").isNotNull()).select(
        "reading_id", "sensor_id", "machine_id", "line_id", "sensor_type",
        F.col("raw_unit").alias("unit"), F.col("raw_value").alias("value"), "event_time", "dq_issue", "batch_id", "source_file", "processed_at", "dt",
    )
    return silver, rejects


def write(frame: DataFrame, path: str) -> None:
    (frame.repartition("dt")
     .sortWithinPartitions("event_time", "sensor_id")
     .write.mode("overwrite").partitionBy("dt").parquet(path))


def run(spark: SparkSession, lake_root: str, dates: list[str] | None, catalog: DataFrame) -> dict:
    bronze = read_bronze(spark, lake_root)
    silver, rejects = transform(bronze, catalog, dates)
    silver = silver.cache()
    rejects = rejects.cache()

    scope = bronze.where(F.col("dt").cast("string").isin(dates)) if dates else bronze
    stats = {"bronze": scope.count(), "silver": silver.count(), "rejeitadas": rejects.count()}
    stats["duplicadas"] = stats["bronze"] - stats["silver"] - stats["rejeitadas"]

    write(silver, lake_path(lake_root, SILVER_TABLE))
    if stats["rejeitadas"]:
        write(rejects, lake_path(lake_root, SILVER_REJECTS))
    return stats


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dates", help="datas (dt) separadas por vírgula; vazio = todas")
    parser.add_argument("--lake", default=None, help="raiz do lakehouse (padrão: s3a://$S3_BUCKET)")
    return parser.parse_args(argv)


def main(argv: list[str]) -> None:
    from dotenv import load_dotenv

    load_dotenv()
    args = parse_args(argv)
    lake_root = args.lake or default_lake_root()
    spark = build_spark("acmetech-bronze-to-silver", lake_root)
    stats = run(spark, lake_root, parse_dates(args.dates), catalog_dataframe(spark))
    print(f"silver: {stats['bronze']} lidas da bronze → {stats['silver']} na silver, "
          f"{stats['rejeitadas']} reprovadas no catálogo, {stats['duplicadas']} duplicadas removidas")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
