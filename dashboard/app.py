"""Dashboard da Entrega 2 — lê SOMENTE a camada Gold.

    streamlit run dashboard/app.py

Quatro visões, cada uma respondendo a uma pergunta do negócio:

  1. Saúde do parque     — quais máquinas precisam de atenção hoje?
  2. Linhas de produção  — qual linha está pior, e em que hora do dia?
  3. Séries por sensor   — como cada grandeza evoluiu, contra a faixa normal?
  4. Qualidade de dados  — quanto do que chegou foi aproveitado, e por quê não?

O dashboard nunca lê Bronze nem Silver: se um número aparece aqui, ele saiu
de uma tabela Gold que passou pelas verificações de qualidade do DAG.
"""

from __future__ import annotations

import os

import altair as alt
import pandas as pd
import pyarrow.dataset as ds
import streamlit as st
from dotenv import load_dotenv
from pyarrow import fs

load_dotenv()

st.set_page_config(page_title="AcmeTech · Plataforma IoT", layout="wide")

STATUS_CORES = {"ok": "#2e7d32", "atencao": "#f9a825", "critico": "#c62828"}
STATUS_ROTULO = {"ok": "OK", "atencao": "Atenção", "critico": "Crítico"}


@st.cache_resource
def s3() -> fs.S3FileSystem:
    endpoint = os.environ["S3_ENDPOINT"]
    scheme, _, host = endpoint.partition("://")
    return fs.S3FileSystem(
        access_key=os.environ["S3_ACCESS_KEY"],
        secret_key=os.environ["S3_SECRET_KEY"],
        endpoint_override=host,
        scheme=scheme or "http",
        region="us-east-1",
        allow_bucket_creation=False,
    )


@st.cache_data(ttl=60)
def gold(table: str) -> pd.DataFrame:
    """Lê uma tabela Gold (Parquet, particionada dt=) do object storage."""
    path = f"{os.environ.get('S3_BUCKET', 'lakehouse')}/gold/{table}"
    try:
        dataset = ds.dataset(path, filesystem=s3(), format="parquet", partitioning="hive",
                             exclude_invalid_files=True)
        frame = dataset.to_table().to_pandas()
    except (FileNotFoundError, OSError):
        return pd.DataFrame()
    if "dt" in frame:
        frame["dt"] = pd.to_datetime(frame["dt"].astype(str)).dt.date
    return frame


diario = gold("machine_daily")
horario = gold("sensor_hourly")
qualidade = gold("data_quality_daily")
linhas_dia = gold("line_daily")
linhas_hora = gold("line_hourly")
alertas_df = gold("sensor_alerts")
clima_df = gold("weather_correlation_hourly")
qualidade_runs = gold("data_quality_runs")

st.title("AcmeTech · Plataforma de Dados IoT")
if diario.empty:
    st.warning("Nenhum dado na camada Gold ainda. Dispare o DAG `acmetech_lakehouse` "
               "no Airflow (http://localhost:8080) e recarregue esta página.")
    st.stop()

# ── filtros ──────────────────────────────────────────────────────────────────
datas = sorted(diario["dt"].unique())
with st.sidebar:
    st.header("Filtros")
    dia = st.select_slider("Dia", options=datas, value=datas[-1])
    linhas = sorted(diario["line_id"].unique())
    linhas_sel = st.multiselect("Linhas", linhas, default=linhas)
    st.caption("Fonte: camada Gold (s3://lakehouse/gold). Atualiza a cada 60 s.")

dia_df = diario[(diario["dt"] == dia) & (diario["line_id"].isin(linhas_sel))]

# ── 1. saúde do parque ───────────────────────────────────────────────────────
st.subheader(f"1 · Saúde do parque em {dia:%d/%m/%Y}")
c1, c2, c3, c4, c5, c6 = st.columns(6)
c1.metric("Máquinas", len(dia_df))
c6.metric("Disponibilidade média", f"{dia_df['availability'].mean():.1%}")
c2.metric("Em atenção / críticas",
          f"{(dia_df['health_status'] == 'atencao').sum()} / {(dia_df['health_status'] == 'critico').sum()}")
c3.metric("Leituras", f"{int(dia_df['n_readings'].sum()):,}".replace(",", "."))
c4.metric("Violações de alerta", int(dia_df["n_alert_breach"].sum()))
c5.metric("Energia (kWh)", f"{dia_df['energy_kwh_est'].sum():,.0f}".replace(",", "."))

ordem = dia_df["health_status"].map({"critico": 0, "atencao": 1, "ok": 2})
tabela = dia_df.assign(status=dia_df["health_status"].map(STATUS_ROTULO), _ordem=ordem).sort_values(
    ["_ordem", "machine_id"])[[
    "status", "line_name", "machine_id", "machine_model", "n_readings", "availability", "completeness",
    "pct_out_of_normal", "n_alert_breach", "pct_alert_breach", "avg_temperature_c", "max_temperature_c",
    "avg_vibration_mm_s", "max_vibration_mm_s", "avg_pressure_bar", "avg_power_kw",
]]
st.dataframe(
    tabela, hide_index=True, use_container_width=True,
    column_config={
        "status": "Status", "line_name": "Linha", "machine_id": "Máquina",
        "machine_model": "Modelo", "n_readings": "Leituras",
        "availability": st.column_config.ProgressColumn("Disponibilidade", min_value=0, max_value=1,
                                                        format="percent"),
        "completeness": st.column_config.ProgressColumn("Completude", min_value=0, max_value=1,
                                                        format="percent"),
        "pct_out_of_normal": st.column_config.NumberColumn("Fora da faixa", format="percent"),
        "n_alert_breach": "Alertas",
        "pct_alert_breach": st.column_config.NumberColumn("% alertas", format="percent"),
        "avg_temperature_c": st.column_config.NumberColumn("Temp. média (°C)", format="%.1f"),
        "max_temperature_c": st.column_config.NumberColumn("Temp. máx (°C)", format="%.1f"),
        "avg_vibration_mm_s": st.column_config.NumberColumn("Vib. média (mm/s)", format="%.2f"),
        "max_vibration_mm_s": st.column_config.NumberColumn("Vib. máx (mm/s)", format="%.2f"),
        "avg_pressure_bar": st.column_config.NumberColumn("Pressão (bar)", format="%.2f"),
        "avg_power_kw": st.column_config.NumberColumn("Potência (kW)", format="%.1f"),
    },
)

if len(datas) > 1:
    tendencia = (diario[diario["line_id"].isin(linhas_sel)]
                 .groupby(["dt", "health_status"]).size().reset_index(name="maquinas"))
    tendencia["dia"] = pd.to_datetime(tendencia["dt"]).dt.strftime("%d/%m/%Y")
    st.altair_chart(
        alt.Chart(tendencia).mark_bar().encode(
            x=alt.X("dia:O", title="Dia", sort=None, axis=alt.Axis(labelAngle=0)),
            y=alt.Y("maquinas:Q", title="Máquinas"),
            color=alt.Color("health_status:N", title="Status",
                            scale=alt.Scale(domain=list(STATUS_CORES), range=list(STATUS_CORES.values()))),
        ).properties(height=180),
        use_container_width=True,
    )

# ── 2. linhas de produção ────────────────────────────────────────────────────
st.subheader("2 · Linhas de produção")
ld = linhas_dia[(linhas_dia["dt"] == dia) & (linhas_dia["line_id"].isin(linhas_sel))] \
    if not linhas_dia.empty else linhas_dia
if ld.empty:
    st.info("Sem indicadores por linha para este dia.")
else:
    st.dataframe(
        ld.sort_values("line_id")[[
            "line_name", "n_machines", "availability", "worst_machine_availability", "completeness",
            "n_alert_breach", "pct_out_of_normal", "max_temperature_c", "max_vibration_mm_s",
            "energy_kwh_est", "machines_critico", "machines_atencao"]],
        hide_index=True, use_container_width=True,
        column_config={
            "line_name": "Linha", "n_machines": "Máquinas",
            "availability": st.column_config.ProgressColumn("Disponibilidade", min_value=0, max_value=1,
                                                            format="percent"),
            "worst_machine_availability": st.column_config.NumberColumn("Pior máquina", format="percent"),
            "completeness": st.column_config.NumberColumn("Completude", format="percent"),
            "n_alert_breach": "Alertas",
            "pct_out_of_normal": st.column_config.NumberColumn("Fora da faixa", format="percent"),
            "max_temperature_c": st.column_config.NumberColumn("Temp. máx (°C)", format="%.1f"),
            "max_vibration_mm_s": st.column_config.NumberColumn("Vib. máx (mm/s)", format="%.2f"),
            "energy_kwh_est": st.column_config.NumberColumn("Energia (kWh)", format="%.0f"),
            "machines_critico": "Críticas", "machines_atencao": "Em atenção",
        },
    )
    lh = linhas_hora[(linhas_hora["dt"] == dia) & (linhas_hora["line_id"].isin(linhas_sel))]
    st.altair_chart(
        alt.Chart(lh).mark_line(point=True).encode(
            x=alt.X("event_hour:T", title="Hora (UTC)"),
            y=alt.Y("availability:Q", title="Disponibilidade", axis=alt.Axis(format="%"),
                    scale=alt.Scale(domain=[0, 1])),
            color=alt.Color("line_name:N", title="Linha"),
            tooltip=["line_name:N", "event_hour:T", alt.Tooltip("availability:Q", format=".1%"),
                     "n_machines_reporting:Q", "n_alert_breach:Q", "max_temperature_c:Q"],
        ).properties(height=240),
        use_container_width=True,
    )
    st.caption("Disponibilidade: fração das janelas de 15 min em que a máquina reportou todos os "
               "sensores sem violar o limiar de alerta (ver docs/camadas.md).")

# ── 3. séries por sensor ─────────────────────────────────────────────────────
st.subheader("3 · Séries horárias por sensor")
h = horario[(horario["dt"] == dia) & (horario["line_id"].isin(linhas_sel))]
col_a, col_b = st.columns(2)
maquina = col_a.selectbox("Máquina", sorted(h["machine_id"].unique()))
grandezas = sorted(h["sensor_type"].unique())
grandeza = col_b.selectbox("Grandeza", grandezas,
                           index=grandezas.index("temperature") if "temperature" in grandezas else 0)
serie = h[(h["machine_id"] == maquina) & (h["sensor_type"] == grandeza)].sort_values("event_hour")

if serie.empty:
    st.info("Sem dados para esta seleção.")
else:
    unidade = serie["unit"].iloc[0]
    base = alt.Chart(serie).encode(x=alt.X("event_hour:T", title="Hora (UTC)"))
    faixa = base.mark_area(opacity=0.15, color="#2e7d32").encode(
        y=alt.Y("normal_min:Q", title=unidade), y2="normal_max:Q")
    extremos = base.mark_area(opacity=0.25, color="#1565c0").encode(y="min_value:Q", y2="max_value:Q")
    media = base.mark_line(color="#1565c0", point=True).encode(
        y="avg_value:Q",
        tooltip=["event_hour:T", "n_readings:Q", "avg_value:Q", "min_value:Q", "max_value:Q",
                 "p95_value:Q", "n_out_of_normal:Q", "n_alert_breach:Q"])
    alertas = (alt.Chart(serie.head(1)).mark_rule(color="#c62828", strokeDash=[4, 4])
               .encode(y="alert_max:Q"))
    st.altair_chart((faixa + extremos + media + alertas).properties(height=320),
                    use_container_width=True)
    st.caption("Faixa verde: normal (catálogo). Faixa azul: mínimo–máximo da hora. "
               "Linha azul: média. Tracejado vermelho: limiar de alerta superior.")

# ── 3. qualidade de dados ────────────────────────────────────────────────────
st.subheader("4 · Qualidade de dados")
if qualidade.empty:
    st.info("Sem métricas de qualidade ainda.")
else:
    q = qualidade.sort_values("dt").copy()
    q["dia"] = pd.to_datetime(q["dt"]).dt.strftime("%d/%m/%Y")
    q1, q2 = st.columns([2, 1])
    longo = q.melt(id_vars="dia", value_vars=["silver_rows", "rejected_rows"],
                   var_name="destino", value_name="leituras")
    longo["destino"] = longo["destino"].map({"silver_rows": "aproveitadas (Silver)",
                                             "rejected_rows": "reprovadas no catálogo"})
    q1.altair_chart(
        alt.Chart(longo).mark_bar().encode(
            x=alt.X("dia:O", title="Dia", sort=None, axis=alt.Axis(labelAngle=0)), y=alt.Y("leituras:Q", title="Leituras"),
            color=alt.Color("destino:N", title=None)).properties(height=220),
        use_container_width=True,
    )
    hoje = qualidade[qualidade["dt"] == dia]
    if not hoje.empty:
        linha = hoje.iloc[0]
        q2.metric("Taxa de reprovação no dia", f"{linha['reject_rate']:.2%}")
        motivos = linha["reject_reasons"]
        if motivos:
            q2.dataframe(pd.DataFrame(list(dict(motivos).items()), columns=["motivo", "leituras"]),
                         hide_index=True)
    st.caption("Registros que violam o contrato JSON nem chegam à Bronze (quarentena da "
               "ingestão); aqui aparecem as leituras válidas no contrato, mas reprovadas "
               "na conformidade com o catálogo durante o Bronze → Silver.")

if not qualidade_runs.empty:
    qr = qualidade_runs[qualidade_runs["dt"] == dia]
    if not qr.empty:
        st.markdown("**Execuções de qualidade registradas na entrada e saída das camadas**")
        st.dataframe(
            qr[["layer", "category", "check_name", "passed", "total_records",
                "invalid_records", "completeness", "detail"]],
            hide_index=True,
            use_container_width=True,
        )

# ── 5. streaming: alertas e clima (Entrega 3) ────────────────────────────────
st.subheader("5 · Alertas de streaming e enriquecimento climático")
col_al, col_cl = st.columns(2)
with col_al:
    if alertas_df.empty:
        st.info("Nenhum alerta de streaming gravado ainda (`gold/sensor_alerts`).")
    else:
        al_dia = alertas_df[alertas_df["dt"] == dia]
        st.metric("Alertas emitidos no dia", len(al_dia))
        if not al_dia.empty:
            st.dataframe(
                al_dia.sort_values("detected_at", ascending=False)[[
                    "event_time", "machine_id", "sensor_id", "rule",
                    "severity", "value", "latency_ms", "message"
                ]].head(20),
                hide_index=True,
                use_container_width=True,
            )

with col_cl:
    if clima_df.empty:
        st.info("Sem correlação climática ainda (`gold/weather_correlation_hourly`).")
    else:
        cl_dia = clima_df[(clima_df["dt"] == dia) & (clima_df["line_id"].isin(linhas_sel))]
        if not cl_dia.empty:
            status_clima = ", ".join(sorted(cl_dia["weather_status"].dropna().unique()))
            st.metric("Status da API de clima", status_clima or "unavailable")
            ok_clima = cl_dia[cl_dia["weather_status"] == "ok"]
            if not ok_clima.empty:
                st.altair_chart(
                    alt.Chart(ok_clima).mark_line(point=True).encode(
                        x=alt.X("event_hour:T", title="Hora (UTC)"),
                        y=alt.Y("ambient_temperature_c:Q", title="Temp. ambiente (°C)"),
                        tooltip=["line_name:N", "event_hour:T",
                                 "ambient_temperature_c:Q", "ambient_humidity_pct:Q",
                                 "avg_temperature_c:Q"],
                    ).properties(height=240),
                    use_container_width=True,
                )
