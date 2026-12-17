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
from pyspark.sql import functions as F  # noqa: E402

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
    # 4 janelas de 15 min (23:00–23:59); a das 23:00 tem a violação → 3/4
    assert m1.planned_windows == 4 and m1.available_windows == 3
    assert m1.availability == pytest.approx(0.75)
    assert m1.health_status == "critico"  # disponibilidade < 80%
    assert diario[("2026-03-01", "M-002")].availability == pytest.approx(1.0)
    assert m1.completeness == pytest.approx(1.0, abs=0.01)
    assert diario[("2026-03-01", "M-002")].health_status == "ok"

    qualidade = {str(r.dt): r for r in spark.read.parquet(str(lake / common.GOLD_DATA_QUALITY)).collect()}
    assert sum(r.rejected_rows for r in qualidade.values()) == 3
    assert sum(r.silver_rows for r in qualidade.values()) == stats["silver"]


def test_gold_por_linha_de_producao(spark, catalogo, lake):
    bronze_to_silver.run(spark, str(lake), None, catalogo)
    stats = silver_to_gold.run(spark, str(lake), None)
    # 2 linhas × 2 horas; 2 linhas × 2 dias
    assert stats["line_hourly"] == 4 and stats["line_daily"] == 4

    horas = spark.read.parquet(str(lake / common.GOLD_LINE_HOURLY))
    assert horas.groupBy().sum("n_readings").collect()[0][0] == stats["silver"]
    l1 = horas.where("line_id = 'L-01' and dt = '2026-03-01'").collect()[0]
    assert l1.n_machines_reporting == 1 and l1.max_temperature_c == 200.0
    assert l1.availability == pytest.approx(0.75)

    dias = {(str(r.dt), r.line_id): r
            for r in spark.read.parquet(str(lake / common.GOLD_LINE_DAILY)).collect()}
    assert dias[("2026-03-01", "L-01")].machines_critico == 1
    assert dias[("2026-03-01", "L-02")].availability == pytest.approx(1.0)


def test_maquina_muda_conta_como_indisponivel(spark):
    """Janela em que a máquina não reporta nada é indisponível, não ignorada."""
    linhas = []
    for maquina, minutos in (("M-001", range(60)), ("M-002", range(30))):
        for minuto in minutos:
            linhas.append(("L-01", maquina, f"{maquina}-TMP", 1772323200 + minuto * 60))
    silver = (spark.createDataFrame(linhas, "line_id string, machine_id string, sensor_id string, ts long")
              .select("line_id", "machine_id", "sensor_id",
                      F.col("ts").cast("timestamp").alias("event_time"),
                      F.to_date(F.col("ts").cast("timestamp")).alias("dt"),
                      F.lit(False).alias("alert_breach")))
    disp = {r.machine_id: (r.planned, r.ok) for r in silver_to_gold.machine_windows(silver)
            .groupBy("machine_id").agg(F.count("*").alias("planned"),
                                      F.sum(F.col("available").cast("int")).alias("ok")).collect()}
    assert disp == {"M-001": (4, 4), "M-002": (4, 2)}


def test_silver_padroniza_unidades(spark, catalogo, tmp_path):
    leituras = [
        leitura("M-001", "L-01", "temperature", 0, valor=149.0, unit="fahrenheit"),
        leitura("M-001", "L-01", "pressure", 0, valor=87.0, unit="psi"),
        leitura("M-001", "L-01", "power", 0, valor=22000.0, unit="W"),
        leitura("M-001", "L-01", "vibration", 0, valor=4.5, unit=" MM/S "),
        leitura("M-001", "L-01", "temperature", 1, valor=float("nan")),
        leitura("M-001", "L-01", "pressure", 1, valor=6.0, unit="litros"),
    ]
    gravar_bronze(tmp_path, leituras)
    bronze_to_silver.run(spark, str(tmp_path), None, catalogo)
    silver = {r.sensor_type: r for r in spark.read.parquet(str(tmp_path / common.SILVER_TABLE)).collect()}
    assert silver["temperature"].value == pytest.approx(65.0) and silver["temperature"].unit == "celsius"
    assert silver["temperature"].raw_value == 149.0 and silver["temperature"].raw_unit == "fahrenheit"
    assert silver["temperature"].unit_converted
    assert silver["pressure"].value == pytest.approx(5.998, abs=1e-3) and silver["pressure"].unit == "bar"
    assert silver["power"].value == pytest.approx(22.0) and silver["power"].unit == "kw"
    assert silver["vibration"].unit == "mm_s" and not silver["vibration"].unit_converted

    motivos = sorted(r.dq_issue for r in spark.read.parquet(str(tmp_path / common.SILVER_REJECTS)).collect())
    assert motivos == ["invalid_value", "unit_mismatch"]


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
