#!/usr/bin/env bash
# Teste ponta a ponta da Entrega 2 contra a plataforma no ar (docker compose up).
#
#   ./scripts/smoke_test_e2.sh [DIA]        # padrão: 2026-03-01
#
# Verifica, nesta ordem:
#   1. o DAG carrega no Airflow sem erro de importação;
#   2. uma execução para DIA termina com sucesso (todas as tarefas verdes,
#      incluindo as verificações de qualidade);
#   3. Silver e Gold existem para DIA e reconciliam (soma da Gold = Silver);
#   4. REEXECUTAR o DAG para o mesmo dia não muda nenhuma contagem;
#   5. o dashboard responde.
set -euo pipefail
cd "$(dirname "$0")/.."

DIA=${1:-2026-03-01}
PY=${PY:-.venv/bin/python}
DC="docker compose"

verde() { printf '\033[32m  ok\033[0m %s\n' "$1"; }
falha() { printf '\033[31m  FALHOU\033[0m %s\n' "$1"; exit 1; }
airflow() { $DC exec -T airflow airflow "$@" 2>/dev/null; }

executar_dag() {
  local antes depois
  antes=$(airflow dags list-runs acmetech_lakehouse -o plain | grep -c manual__ || true)
  airflow dags trigger acmetech_lakehouse -c "{\"dia\": \"$DIA\"}" >/dev/null
  for _ in $(seq 1 80); do
    sleep 10
    estado=$(airflow dags list-runs acmetech_lakehouse -o plain | grep manual__ | head -1 | awk '{print $3}')
    depois=$(airflow dags list-runs acmetech_lakehouse -o plain | grep -c manual__ || true)
    if [ "$depois" -gt "$antes" ] && { [ "$estado" = success ] || [ "$estado" = failed ]; }; then
      echo "$estado"; return
    fi
  done
  echo timeout
}

contar() {
  $PY - "$DIA" <<'PY'
import os, sys
import pyarrow.compute as pc, pyarrow.dataset as ds
from dotenv import load_dotenv
from pyarrow import fs

load_dotenv(".env")
scheme, _, host = os.environ["S3_ENDPOINT"].partition("://")
s3 = fs.S3FileSystem(access_key=os.environ["S3_ACCESS_KEY"], secret_key=os.environ["S3_SECRET_KEY"],
                     endpoint_override=host, scheme=scheme, region="us-east-1")
bucket, dia = os.environ["S3_BUCKET"], sys.argv[1]

def tabela(nome):
    t = ds.dataset(f"{bucket}/{nome}", filesystem=s3, format="parquet", partitioning="hive",
                   exclude_invalid_files=True).to_table()
    return t.filter(pc.equal(pc.cast(t["dt"], "string"), dia))

silver = tabela("silver/sensor_readings")
horas = tabela("gold/sensor_hourly")
diario = tabela("gold/machine_daily")
print(silver.num_rows, pc.sum(horas["n_readings"]).as_py() or 0, diario.num_rows,
      len(pc.unique(silver["reading_id"])))
PY
}

echo "== 1. DAG carregado"
airflow dags list-import-errors | grep -q "No data found" \
  && verde "nenhum erro de importação" || falha "o Airflow reportou erro de importação"
airflow dags unpause acmetech_lakehouse >/dev/null

echo "== 2. execução para $DIA"
[ "$(executar_dag)" = success ] && verde "DAG terminou com sucesso" \
  || falha "a execução do DAG não terminou com sucesso (veja a UI em http://localhost:8080)"

echo "== 3. Silver e Gold"
read -r SILVER GOLD MAQ UNICOS <<<"$(contar)"
[ "$SILVER" -gt 0 ] && verde "silver tem $SILVER leituras em dt=$DIA" || falha "silver vazia"
[ "$SILVER" = "$UNICOS" ] && verde "nenhum reading_id duplicado" || falha "duplicatas na silver"
[ "$SILVER" = "$GOLD" ] && verde "gold reconcilia com a silver ($GOLD)" || falha "gold=$GOLD silver=$SILVER"
[ "$MAQ" -gt 0 ] && verde "machine_daily tem $MAQ máquinas" || falha "machine_daily vazia"

echo "== 4. reexecução idempotente"
[ "$(executar_dag)" = success ] || falha "a reexecução falhou"
read -r SILVER2 GOLD2 MAQ2 _ <<<"$(contar)"
[ "$SILVER2 $GOLD2 $MAQ2" = "$SILVER $GOLD $MAQ" ] \
  && verde "mesmas contagens após reexecutar ($SILVER2 / $GOLD2 / $MAQ2)" \
  || falha "contagens mudaram: antes $SILVER/$GOLD/$MAQ, depois $SILVER2/$GOLD2/$MAQ2"

echo "== 5. dashboard"
curl -fsS http://localhost:8501/_stcore/health >/dev/null \
  && verde "dashboard no ar em http://localhost:8501" || falha "dashboard não respondeu"

printf '\n\033[32mEntrega 2: todas as verificações passaram.\033[0m\n'
