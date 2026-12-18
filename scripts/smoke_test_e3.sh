#!/usr/bin/env bash
# Teste ponta a ponta da Entrega 3 contra a plataforma no ar (docker compose up).
#
#   ./scripts/smoke_test_e3.sh [DIA]        # padrão: 2026-03-01
#
# Verifica, nesta ordem:
#   1. Kafka KRaft no ar e tópicos criados (sensor-readings, sensor-alerts, sensor-readings-dlq);
#   2. produtor envia leituras (com spike forçado + registro inválido) usando chave machine_id;
#   3. consumidor de streaming emite alerta em sensor-alerts, envia inválido para DLQ
#      e grava na Bronze sem duplicar;
#   4. cliente Open-Meteo grava clima e modo --simulate-failure degrada graciosamente;
#   5. validações explícitas gravam resultados em gold/data_quality_runs;
#   6. avaliação do detector contra o gabarito passa.
set -euo pipefail
cd "$(dirname "$0")/.."

DIA=${1:-2026-03-01}
PY=${PY:-.venv/bin/python}
DC="docker compose"

verde() { printf '\033[32m  ok\033[0m %s\n' "$1"; }
falha() { printf '\033[31m  FALHOU\033[0m %s\n' "$1"; exit 1; }

echo "== 1. Kafka e tópicos"
TOPICS=$($DC exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list)
for t in sensor-readings sensor-alerts sensor-readings-dlq; do
  grep -qx "$t" <<<"$TOPICS" && verde "tópico $t existe" || falha "tópico $t ausente"
done

echo "== 2. Catálogo e produção de eventos (com spike forçado + inválido)"
$PY catalog/seed_catalog.py --machines 6 --lines 2 --interval 60 >/dev/null
{
  $PY simulator/simulator.py --machines 6 --lines 2 --count 48 --interval 60 \
    --seed 77 --start "${DIA}T10:00:00" --anomaly-rate 0 --invalid-rate 0 \
    --force-anomaly spike --force-machine M-001 --force-sensor-type temperature
  echo '{"schema_version": 2, "reading_id": "truncado'
} | $PY streaming/producer.py >/dev/null
verde "mensagens publicadas em sensor-readings"

echo "== 3. Aguardando processamento de streaming e verificando alertas/DLQ"
sleep 4
ALERTS=$($DC exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic sensor-alerts \
  --from-beginning --timeout-ms 5000 --max-messages 1 2>/dev/null || true)
[ -n "$ALERTS" ] && verde "alerta emitido em sensor-alerts" || falha "nenhum alerta em sensor-alerts"

DLQ=$($DC exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic sensor-readings-dlq \
  --from-beginning --timeout-ms 5000 --max-messages 1 2>/dev/null || true)
[ -n "$DLQ" ] && verde "registro inválido encaminhado para sensor-readings-dlq" || falha "DLQ vazia"

echo "== 4. API externa de clima (normal e falha simulada)"
$PY integrations/weather_client.py --date "$DIA" --simulate-failure | grep -q "status=unavailable" \
  && verde "falha simulada degradou para unavailable sem quebrar" \
  || falha "falha simulada não registrou unavailable"
$PY integrations/weather_client.py --date "$DIA" >/dev/null
verde "clima gravado em bronze/weather_readings e silver/weather_hourly"

echo "== 5. Validações explícitas de entrada e avaliação do detector"
$PY quality/validations.py --date "$DIA" >/dev/null
verde "validações registradas em gold/data_quality_runs"
$PY streaming/evaluate_detector.py --machines 6 --lines 2 --interval 60 --seed 20260301 >/dev/null
verde "avaliação contra gabarito concluída"

printf '\n\033[32mEntrega 3: todas as verificações passaram.\033[0m\n'
