"""Testes dos jobs Spark (Bronze → Silver → Gold) em disco local, sem Docker.

Montam uma Bronze de verdade com o próprio código da ingestão (to_table +
Parquet particionado), rodam os jobs e verificam as garantias da Entrega 2:
deduplicação, conformidade com o catálogo, enriquecimento, agregações e
idempotência da reexecução.
"""

import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow.parquet as pq
import pytest

pytest.importorskip("pyspark")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from catalog.seed_catalog import machine_document  # noqa: E402
from ingest.ingest_bronze import to_table  # noqa: E402
from simulator.simulator import SENSOR_PROFILES, sensor_id_of  # noqa: E402
from spark import common  # noqa: E402
from spark.jobs import bronze_to_silver, silver_to_gold  # noqa: E402

INICIO = datetime(2026, 3, 1, 23, 0, tzinfo=timezone.utc)
INGERIDO = datetime(2026, 3, 2, 1, 0, tzinfo=timezone.utc)
INTERVALO = 60.0


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = common.build_spark("testes", str(tmp_path_factory.mktemp("lake")))
    yield session
    session.stop()


@pytest.fixture(scope="module")
def catalogo(spark):
    maquinas = [machine_document("L-01", "M-001", INTERVALO),
                machine_document("L-02", "M-002", INTERVALO)]
    return common.catalog_dataframe(spark, maquinas)


def leitura(machine_id, line_id, sensor_type, minuto, valor=None, **extra):
    perfil = SENSOR_PROFILES[sensor_type]
    base = {
        "schema_version": 2,
        "reading_id": str(uuid.uuid4()),
        "line_id": line_id,
        "machine_id": machine_id,
        "sensor_id": sensor_id_of(machine_id, sensor_type),
        "sensor_type": sensor_type,
        "value": perfil.mean if valor is None else valor,
        "unit": perfil.unit,
        "event_time": (INICIO + timedelta(minutes=minuto)).isoformat(),
    }
    base.update(extra)
    return base


def gravar_bronze(raiz: Path, leituras: list[dict]) -> None:
    """Grava como a ingestão grava: uma partição dt= por data UTC do evento."""
    por_data: dict[str, list[dict]] = {}
    for item in leituras:
        data = datetime.fromisoformat(item["event_time"]).astimezone(timezone.utc).date().isoformat()
        por_data.setdefault(data, []).append(item)
    for data, itens in por_data.items():
        destino = raiz / common.BRONZE_TABLE / f"dt={data}"
        destino.mkdir(parents=True, exist_ok=True)
        pq.write_table(to_table(itens, "teste.jsonl", "lote-teste", INGERIDO),
                       destino / "part-0000.parquet")


@pytest.fixture()
def lake(tmp_path):
    """Bronze com 2 máquinas × 4 sensores × 120 min (cruza a meia-noite)."""
    leituras = []
    for machine_id, line_id in (("M-001", "L-01"), ("M-002", "L-02")):
        for sensor_type in SENSOR_PROFILES:
            for minuto in range(120):
                leituras.append(leitura(machine_id, line_id, sensor_type, minuto))
    # uma violação de limiar de alerta e uma leitura fora da faixa normal
    leituras.append(leitura("M-001", "L-01", "temperature", 5, valor=200.0))
    leituras.append(leitura("M-001", "L-01", "vibration", 6,
                            valor=SENSOR_PROFILES["vibration"].mean + 3.5 * 0.8))
    # leituras que o catálogo reprova
    leituras.append(leitura("M-099", "L-01", "temperature", 7))                  # sensor desconhecido
    leituras.append(leitura("M-001", "L-02", "pressure", 8))                     # linha errada
    leituras.append(leitura("M-002", "L-02", "power", 9) | {"unit": "bar"})      # unidade errada
    # a mesma leitura em duas partições (reenvio com event_time corrigido)
    repetida = leitura("M-002", "L-02", "temperature", 10)
    leituras.append(repetida)
    leituras.append(repetida | {"event_time": (INICIO + timedelta(minutes=70)).isoformat()})
    gravar_bronze(tmp_path, leituras)
    return tmp_path


def test_catalogo_achatado_um_por_sensor(catalogo):
    linhas = catalogo.collect()
    assert len(linhas) == 8
    temp = next(r for r in linhas if r.sensor_id == "M-001-TMP")
    assert temp.cat_line_id == "L-01" and temp.cat_unit == "celsius"
    assert temp.normal_min < 65.0 < temp.normal_max
    assert temp.alert_min < temp.normal_min and temp.alert_max > temp.normal_max


def test_silver_limpa_deduplica_e_reprova(spark, catalogo, lake):
    stats = bronze_to_silver.run(spark, str(lake), None, catalogo)
    assert stats == {"bronze": 2 * 4 * 120 + 2 + 3 + 2, "silver": 2 * 4 * 120 + 2 + 1,
                     "rejeitadas": 3, "duplicadas": 1}

    silver = spark.read.parquet(str(lake / common.SILVER_TABLE))
    assert silver.count() == silver.select("reading_id").distinct().count()
    assert {str(r.dt) for r in silver.select("dt").distinct().collect()} == {"2026-03-01", "2026-03-02"}

    motivos = {r.dq_issue for r in spark.read.parquet(str(lake / common.SILVER_REJECTS)).collect()}
    assert motivos == {"unknown_sensor", "catalog_mismatch", "unit_mismatch"}


def test_silver_enriquece_com_catalogo(spark, catalogo, lake):
    bronze_to_silver.run(spark, str(lake), None, catalogo)
    silver = spark.read.parquet(str(lake / common.SILVER_TABLE))
    pico = silver.where("value = 200.0").collect()[0]
    assert pico.alert_breach and pico.out_of_normal_range
    assert pico.line_name == "Linha 01" and pico.machine_model
    assert silver.where("out_of_normal_range").count() == 2
    assert silver.where("alert_breach").count() == 1
    assert silver.where("line_name is null or normal_min is null").count() == 0


def test_silver_reexecucao_nao_duplica(spark, catalogo, lake):
    bronze_to_silver.run(spark, str(lake), None, catalogo)
    antes = spark.read.parquet(str(lake / common.SILVER_TABLE)).count()
    bronze_to_silver.run(spark, str(lake), None, catalogo)
    bronze_to_silver.run(spark, str(lake), ["2026-03-02"], catalogo)
    depois = spark.read.parquet(str(lake / common.SILVER_TABLE))
    assert depois.count() == antes
    # reprocessar só um dia não apaga o outro
    assert depois.where("dt = '2026-03-01'").count() > 0


def test_gold_agregados_consistentes(spark, catalogo, lake):
    bronze_to_silver.run(spark, str(lake), None, catalogo)
    stats = silver_to_gold.run(spark, str(lake), None)
    assert stats["silver"] == 2 * 4 * 120 + 3

    horario = spark.read.parquet(str(lake / common.GOLD_SENSOR_HOURLY))
    assert horario.groupBy().sum("n_readings").collect()[0][0] == stats["silver"]
    # 8 sensores × 2 horas (23h do dia 1 e 0h do dia 2)
    assert horario.count() == 16

    diario = {(str(r.dt), r.machine_id): r
              for r in spark.read.parquet(str(lake / common.GOLD_MACHINE_DAILY)).collect()}
    m1 = diario[("2026-03-01", "M-001")]
    # dia 1 = 60 min × 4 sensores + 2 leituras extras; 1 violação em 242 = 0,41%
    assert m1.n_readings == 242 and m1.n_alert_breach == 1
    assert m1.pct_alert_breach == pytest.approx(1 / 242, abs=1e-4)
    assert m1.health_status == "atencao"
    assert m1.completeness == pytest.approx(1.0, abs=0.01)
    assert diario[("2026-03-01", "M-002")].health_status == "ok"

    qualidade = {str(r.dt): r for r in spark.read.parquet(str(lake / common.GOLD_DATA_QUALITY)).collect()}
    assert sum(r.rejected_rows for r in qualidade.values()) == 3
    assert sum(r.silver_rows for r in qualidade.values()) == stats["silver"]


def test_status_de_saude_por_fracao(spark):
    linhas = [("2026-03-01", "L-01", "M-001", n_alerta, n_fora)
              for n_alerta, n_fora in ((0, 0), (2, 2), (0, 30), (20, 20))]
    base = spark.createDataFrame(linhas, "dt string, line_id string, machine_id string, a int, f int")
    from pyspark.sql import functions as F
    # 1000 leituras, das quais `a` violam o alerta e `f` saem da faixa normal
    silver = (base.withColumn("i", F.explode(F.sequence(F.lit(0), F.lit(999))))
              .withColumn("machine_id", F.concat(F.lit("M-"), F.lpad((F.col("a") + F.col("f")).cast("string"), 3, "0")))
              .select(F.to_date("dt").alias("dt"), "line_id", F.lit("Linha 01").alias("line_name"), "machine_id",
                      F.lit("ACM-800").alias("machine_model"), F.concat("machine_id", F.lit("-TMP")).alias("sensor_id"),
                      F.lit("temperature").alias("sensor_type"), F.lit(65.0).alias("value"),
                      (F.lit(1772323200) + F.col("i") * 60).cast("timestamp").alias("event_time"),
                      F.lit(60.0).alias("sampling_interval_s"),
                      (F.col("i") < F.col("f")).alias("out_of_normal_range"),
                      (F.col("i") < F.col("a")).alias("alert_breach")))
    status = {r.machine_id: r.health_status for r in silver_to_gold.machine_daily(silver).collect()}
    assert status == {"M-000": "ok", "M-004": "ok", "M-030": "atencao", "M-040": "critico"}



def test_gold_reexecucao_idempotente(spark, catalogo, lake):
    bronze_to_silver.run(spark, str(lake), None, catalogo)
    primeira = silver_to_gold.run(spark, str(lake), None)
    segunda = silver_to_gold.run(spark, str(lake), None)
    assert primeira == segunda
    assert spark.read.parquet(str(lake / common.GOLD_SENSOR_HOURLY)).count() == primeira["sensor_hourly"]
