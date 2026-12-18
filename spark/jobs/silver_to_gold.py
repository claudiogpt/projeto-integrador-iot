"""Silver → Gold: tabelas agregadas para o dashboard e para a Entrega 3.

    python spark/jobs/silver_to_gold.py [--dates 2026-03-01] [--lake s3a://lakehouse]

Tabelas produzidas (Parquet, particionadas por dt):

  gold/sensor_hourly        uma linha por sensor × hora: n, média, mín, máx,
                            desvio-padrão, p95, leituras fora da faixa normal e
                            violações de limiar de alerta.
  gold/machine_daily        uma linha por máquina × dia: volume, completude
                            (recebidas / esperadas pelo intervalo de amostragem
                            do catálogo), DISPONIBILIDADE, % fora da faixa,
                            alertas, indicadores por grandeza e um status de
                            saúde (ok/atencao/critico).
  gold/line_hourly          uma linha por linha de produção × hora: máquinas
                            reportando, disponibilidade, médias e picos por
                            grandeza, fora da faixa e alertas.
  gold/line_daily           uma linha por linha de produção × dia: disponibilidade
                            média e pior máquina, alertas, energia, picos e
                            contagem de máquinas em atenção/críticas.
  gold/data_quality_daily   uma linha por dia: leituras na Silver, reprovadas no
                            catálogo e distribuição dos motivos.

Disponibilidade (ver README, seção 10): o dia é fatiado em janelas de
AVAILABILITY_WINDOW_MIN minutos. Uma máquina está DISPONÍVEL numa janela quando
todos os seus sensores reportaram nela e nenhuma leitura violou o limiar de
alerta. O tempo planejado são as janelas em que a planta reportou (alguma
máquina enviou dado); janela sem dado de uma máquina conta como indisponível.

    disponibilidade = janelas disponíveis / janelas planejadas

Idempotente pelo mesmo mecanismo da Silver: sobrescrita dinâmica de partição.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from spark.common import (  # noqa: E402
    GOLD_DATA_QUALITY,
    GOLD_LINE_DAILY,
    GOLD_LINE_HOURLY,
    GOLD_MACHINE_DAILY,
    GOLD_SENSOR_HOURLY,
    GOLD_WEATHER_CORRELATION,
    SILVER_REJECTS,
    SILVER_TABLE,
    WEATHER_SILVER_TABLE,
    build_spark,
    default_lake_root,
    lake_path,
    parse_dates,
)

# Status de saúde da máquina no dia. Regras simples, explícitas e relativas ao
# volume (frações, não contagens absolutas: um dia inteiro a 1 leitura/min
# sempre acumula alguma violação). O detector estatístico de verdade é escopo
# da Entrega 3. Limites documentados no README.
CRITICAL_ALERT_RATE = 0.01       # > 1% das leituras violando limiar de alerta
CRITICAL_COMPLETENESS = 0.90     # < 90% das leituras esperadas recebidas
ATTENTION_ALERT_RATE = 0.0025    # > 0,25% violando limiar de alerta
ATTENTION_OUT_OF_RANGE = 0.02    # > 2% fora da faixa normal
ATTENTION_COMPLETENESS = 0.95    # < 95% das leituras esperadas recebidas
CRITICAL_AVAILABILITY = 0.80     # < 80% do tempo planejado disponível
ATTENTION_AVAILABILITY = 0.95    # < 95% do tempo planejado disponível

AVAILABILITY_WINDOW_MIN = 15


def avg_of(sensor_type: str, name: str, digits: int = 3):
    return F.round(F.avg(F.when(F.col("sensor_type") == sensor_type, F.col("value"))), digits).alias(name)


def max_of(sensor_type: str, name: str):
    return F.max(F.when(F.col("sensor_type") == sensor_type, F.col("value"))).alias(name)


def machine_windows(silver: DataFrame) -> DataFrame:
    """Grade máquina × janela de AVAILABILITY_WINDOW_MIN min com a flag `available`.

    A grade cruza TODAS as janelas planejadas do dia (aquelas em que alguma
    máquina reportou) com todas as máquinas do dia, então uma janela em que
    a máquina ficou muda aparece como indisponível, e não some do cálculo.
    """
    window_start = F.window("event_time", f"{AVAILABILITY_WINDOW_MIN} minutes").start
    observed = (
        silver.withColumn("window_start", window_start)
        .groupBy("dt", "line_id", "machine_id", "window_start")
        .agg(F.countDistinct("sensor_id").alias("sensors_reporting"),
             F.sum(F.col("alert_breach").cast("int")).alias("alerts"))
    )
    machines = (silver.groupBy("dt", "line_id", "machine_id")
                .agg(F.countDistinct("sensor_id").alias("sensors_expected")))
    planned = silver.select("dt", window_start.alias("window_start")).distinct()
    grid = machines.join(planned, "dt").join(
        observed, ["dt", "line_id", "machine_id", "window_start"], "left")
    return grid.withColumn(
        "available",
        F.coalesce((F.col("sensors_reporting") >= F.col("sensors_expected"))
                   & (F.col("alerts") == 0), F.lit(False)),
    )


def sensor_hourly(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy("dt", "event_hour", "line_id", "machine_id", "sensor_id", "sensor_type", "unit")
        .agg(
            F.count("*").alias("n_readings"),
            F.round(F.avg("value"), 4).alias("avg_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
            F.round(F.stddev_samp("value"), 4).alias("stddev_value"),
            F.percentile_approx("value", 0.95).alias("p95_value"),
            F.sum(F.col("out_of_normal_range").cast("int")).alias("n_out_of_normal"),
            F.sum(F.col("alert_breach").cast("int")).alias("n_alert_breach"),
            F.first("normal_min").alias("normal_min"),
            F.first("normal_max").alias("normal_max"),
            F.first("alert_min").alias("alert_min"),
            F.first("alert_max").alias("alert_max"),
        )
    )


def machine_daily(silver: DataFrame, windows: DataFrame | None = None) -> DataFrame:
    """Indicadores por máquina e dia.

    Completude = recebidas / esperadas. As esperadas saem da janela observada
    no dia (primeira → última leitura da máquina) dividida pelo intervalo de
    amostragem de cada sensor, que vem do catálogo via Silver. Usar a janela, e
    não 24 h, evita punir o primeiro e o último dia de uma simulação parcial.
    """
    per_sensor = (
        silver.groupBy("dt", "line_id", "machine_id", "sensor_id")
        .agg(F.count("*").alias("n"), F.min("event_time").alias("first_ts"),
             F.max("event_time").alias("last_ts"))
    )
    window = (
        per_sensor.groupBy("dt", "machine_id")
        .agg(F.min("first_ts").alias("window_start"), F.max("last_ts").alias("window_end"))
    )
    interval = silver.groupBy("sensor_id").agg(F.max("sampling_interval_s").alias("interval_s"))
    expected = per_sensor.join(window, ["dt", "machine_id"]).join(interval, "sensor_id", "left")
    span = F.col("window_end").cast("long") - F.col("window_start").cast("long")
    expected = (
        expected.withColumn("expected", F.when(F.col("interval_s") > 0,
                                               F.floor(span / F.col("interval_s")) + 1))
        .groupBy("dt", "machine_id")
        .agg(F.sum("expected").alias("expected_readings"),
             F.min("window_start").alias("window_start"),
             F.max("window_end").alias("window_end"))
    )

    windows = machine_windows(silver) if windows is None else windows
    availability = (
        windows.groupBy("dt", "machine_id")
        .agg(F.count("*").alias("planned_windows"),
             F.sum(F.col("available").cast("int")).alias("available_windows"))
        .withColumn("availability", F.round(F.col("available_windows") / F.col("planned_windows"), 4))
    )

    metrics = (
        silver.groupBy("dt", "line_id", "line_name", "machine_id", "machine_model")
        .agg(
            F.count("*").alias("n_readings"),
            F.countDistinct("sensor_id").alias("n_sensors"),
            F.sum(F.col("out_of_normal_range").cast("int")).alias("n_out_of_normal"),
            F.sum(F.col("alert_breach").cast("int")).alias("n_alert_breach"),
            avg_of("temperature", "avg_temperature_c"),
            max_of("temperature", "max_temperature_c"),
            avg_of("vibration", "avg_vibration_mm_s"),
            max_of("vibration", "max_vibration_mm_s"),
            avg_of("pressure", "avg_pressure_bar"),
            avg_of("power", "avg_power_kw"),
            # energia aproximada: potência média × horas observadas
            F.round(F.avg(F.when(F.col("sensor_type") == "power", F.col("value"))), 3).alias("_avg_kw"),
        )
    )
    daily = (metrics.join(expected, ["dt", "machine_id"], "left")
             .join(availability, ["dt", "machine_id"], "left"))
    hours = (F.col("window_end").cast("long") - F.col("window_start").cast("long")) / 3600.0
    daily = (
        daily
        .withColumn("completeness",
                    F.round(F.least(F.lit(1.0), F.col("n_readings") / F.col("expected_readings")), 4))
        .withColumn("pct_out_of_normal", F.round(F.col("n_out_of_normal") / F.col("n_readings"), 4))
        .withColumn("pct_alert_breach", F.round(F.col("n_alert_breach") / F.col("n_readings"), 4))
        .withColumn("energy_kwh_est", F.round(F.col("_avg_kw") * hours, 2))
        .drop("_avg_kw")
        .withColumn(
            "health_status",
            F.when((F.col("pct_alert_breach") > CRITICAL_ALERT_RATE)
                   | (F.col("completeness") < CRITICAL_COMPLETENESS)
                   | (F.col("availability") < CRITICAL_AVAILABILITY), "critico")
            .when((F.col("pct_alert_breach") > ATTENTION_ALERT_RATE)
                  | (F.col("pct_out_of_normal") > ATTENTION_OUT_OF_RANGE)
                  | (F.col("completeness") < ATTENTION_COMPLETENESS)
                  | (F.col("availability") < ATTENTION_AVAILABILITY), "atencao")
            .otherwise("ok"),
        )
    )
    return daily


def line_hourly(silver: DataFrame, windows: DataFrame) -> DataFrame:
    """Indicadores por linha de produção e hora (janela de tempo do dashboard)."""
    hour = F.date_trunc("hour", F.col("window_start")).alias("event_hour")
    availability = (
        windows.groupBy("dt", "line_id", hour)
        .agg(F.round(F.avg(F.col("available").cast("double")), 4).alias("availability"))
    )
    metrics = (
        silver.groupBy("dt", "event_hour", "line_id", "line_name")
        .agg(
            F.count("*").alias("n_readings"),
            F.countDistinct("machine_id").alias("n_machines_reporting"),
            F.sum(F.col("out_of_normal_range").cast("int")).alias("n_out_of_normal"),
            F.sum(F.col("alert_breach").cast("int")).alias("n_alert_breach"),
            avg_of("temperature", "avg_temperature_c"),
            max_of("temperature", "max_temperature_c"),
            avg_of("vibration", "avg_vibration_mm_s"),
            max_of("vibration", "max_vibration_mm_s"),
            avg_of("pressure", "avg_pressure_bar"),
            max_of("pressure", "max_pressure_bar"),
            avg_of("power", "avg_power_kw"),
            max_of("power", "max_power_kw"),
        )
    )
    return metrics.join(availability, ["dt", "line_id", "event_hour"], "left")


def line_daily(daily: DataFrame) -> DataFrame:
    """Indicadores por linha de produção e dia, a partir de machine_daily."""
    return (
        daily.groupBy("dt", "line_id", "line_name")
        .agg(
            F.count("*").alias("n_machines"),
            F.sum("n_readings").alias("n_readings"),
            F.sum("n_alert_breach").alias("n_alert_breach"),
            F.round(F.sum("n_out_of_normal") / F.sum("n_readings"), 4).alias("pct_out_of_normal"),
            F.round(F.avg("availability"), 4).alias("availability"),
            F.min("availability").alias("worst_machine_availability"),
            F.round(F.avg("completeness"), 4).alias("completeness"),
            F.round(F.sum("energy_kwh_est"), 2).alias("energy_kwh_est"),
            F.max("max_temperature_c").alias("max_temperature_c"),
            F.max("max_vibration_mm_s").alias("max_vibration_mm_s"),
            F.sum((F.col("health_status") == "critico").cast("int")).alias("machines_critico"),
            F.sum((F.col("health_status") == "atencao").cast("int")).alias("machines_atencao"),
        )
    )


def data_quality_daily(silver: DataFrame, rejects: DataFrame | None) -> DataFrame:
    good = silver.groupBy("dt").agg(F.count("*").alias("silver_rows"))
    if rejects is None:
        return (good.withColumn("rejected_rows", F.lit(0).cast("long"))
                .withColumn("reject_reasons", F.create_map().cast("map<string,bigint>"))
                .withColumn("reject_rate", F.lit(0.0)))
    reasons = (rejects.groupBy("dt", "dq_issue").agg(F.count("*").alias("n"))
               .groupBy("dt").agg(F.sum("n").alias("rejected_rows"),
                                  F.map_from_entries(F.collect_list(F.struct("dq_issue", "n")))
                                  .alias("reject_reasons")))
    quality = good.join(reasons, "dt", "full_outer").fillna({"silver_rows": 0, "rejected_rows": 0})
    return quality.withColumn(
        "reject_rate",
        F.round(F.col("rejected_rows") / (F.col("silver_rows") + F.col("rejected_rows")), 4),
    )


def read_optional(spark: SparkSession, path: str, dates: list[str] | None) -> DataFrame | None:
    try:
        frame = spark.read.parquet(path)
    except Exception as error:  # caminho inexistente: nenhuma reprovação ainda
        if "PATH_NOT_FOUND" in str(error) or "does not exist" in str(error):
            return None
        raise
    return frame.where(F.col("dt").cast("string").isin(dates)) if dates else frame


def weather_correlation_hourly(lines_hourly: DataFrame, weather: DataFrame) -> DataFrame:
    """Enriquece line_hourly com variáveis climáticas da hora (Entrega 3)."""
    w = (
        weather
        .withColumn("event_hour", F.date_trunc("hour", F.col("observed_hour").cast("timestamp")))
        .select(
            "dt",
            "event_hour",
            "weather_status",
            F.col("temperature_c").alias("ambient_temperature_c"),
            F.col("relative_humidity_pct").alias("ambient_humidity_pct"),
            F.col("precipitation_mm").alias("ambient_precipitation_mm"),
            F.col("wind_speed_kmh").alias("ambient_wind_kmh"),
            F.col("error_reason").alias("weather_error_reason"),
        )
    )
    joined = lines_hourly.join(w, ["dt", "event_hour"], "left")
    return joined.withColumn(
        "weather_status",
        F.coalesce(F.col("weather_status"), F.lit("unavailable")),
    )


def write(frame: DataFrame, path: str) -> None:
    frame.repartition("dt").write.mode("overwrite").partitionBy("dt").parquet(path)


def run(spark: SparkSession, lake_root: str, dates: list[str] | None) -> dict:
    silver = spark.read.parquet(lake_path(lake_root, SILVER_TABLE))
    if dates:
        silver = silver.where(F.col("dt").cast("string").isin(dates))
    silver = silver.cache()
    rejects = read_optional(spark, lake_path(lake_root, SILVER_REJECTS), dates)
    weather = read_optional(spark, lake_path(lake_root, WEATHER_SILVER_TABLE), dates)

    windows = machine_windows(silver).cache()
    hourly = sensor_hourly(silver).cache()
    daily = machine_daily(silver, windows).cache()
    lines_hourly = line_hourly(silver, windows).cache()
    lines_daily = line_daily(daily).cache()
    quality = data_quality_daily(silver, rejects).cache()

    write(hourly, lake_path(lake_root, GOLD_SENSOR_HOURLY))
    write(daily, lake_path(lake_root, GOLD_MACHINE_DAILY))
    write(lines_hourly, lake_path(lake_root, GOLD_LINE_HOURLY))
    write(lines_daily, lake_path(lake_root, GOLD_LINE_DAILY))
    write(quality, lake_path(lake_root, GOLD_DATA_QUALITY))

    weather_rows = 0
    if weather is not None:
        w_corr = weather_correlation_hourly(lines_hourly, weather).cache()
        write(w_corr, lake_path(lake_root, GOLD_WEATHER_CORRELATION))
        weather_rows = w_corr.count()

    return {"sensor_hourly": hourly.count(), "machine_daily": daily.count(),
            "line_hourly": lines_hourly.count(), "line_daily": lines_daily.count(),
            "data_quality_daily": quality.count(), "weather_correlation_hourly": weather_rows,
            "silver": silver.count()}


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
    spark = build_spark("acmetech-silver-to-gold", lake_root)
    stats = run(spark, lake_root, parse_dates(args.dates))
    print(f"gold a partir de {stats['silver']} leituras da silver: "
          f"sensor_hourly={stats['sensor_hourly']} machine_daily={stats['machine_daily']} "
          f"line_hourly={stats['line_hourly']} line_daily={stats['line_daily']} "
          f"data_quality_daily={stats['data_quality_daily']}")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
