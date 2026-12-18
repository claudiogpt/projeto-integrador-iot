# Contrato das camadas do lakehouse (Medallion)

Cada tabela abaixo é um **contrato**: quem escreve, em que grão, com que chave,
como é particionada, como é reescrita e qual esquema garante. Os tipos são os
do Parquet gerado (extraídos de uma execução real, não escritos à mão).

Todas ficam no bucket `lakehouse` do object storage, em Parquet (snappy),
particionadas por `dt` = **data UTC do `event_time`** (layout Hive, `dt=AAAA-MM-DD/`).

| Camada | Tabela | Grão (1 linha =) | Chave | Escrita por | Estratégia de escrita |
|---|---|---|---|---|---|
| Bronze | `bronze/sensor_readings` | leitura válida no contrato | `reading_id` | `ingest/ingest_bronze.py` | ler → mesclar → deduplicar → sobrescrever a partição ([ADR-0003](adr/0003-idempotencia-bronze.md)) |
| Bronze | `quarantine/sensor_readings` | linha que violou o contrato JSON | `batch` + `line` | `ingest/ingest_bronze.py` | um JSON Lines por lote, chave = hash do arquivo |
| Silver | `silver/sensor_readings` | leitura limpa, padronizada e enriquecida | `reading_id` | `spark/jobs/bronze_to_silver.py` | sobrescrita dinâmica da partição `dt` ([ADR-0005](adr/0005-silver-gold-sobrescrita-dinamica.md)) |
| Silver | `quarantine/silver_sensor_readings` | leitura reprovada na conformidade | `reading_id` | `spark/jobs/bronze_to_silver.py` | idem |
| Gold | `gold/sensor_hourly` | sensor × hora | `sensor_id`, `event_hour` | `spark/jobs/silver_to_gold.py` | idem |
| Gold | `gold/machine_daily` | máquina × dia | `machine_id`, `dt` | `spark/jobs/silver_to_gold.py` | idem |
| Gold | `gold/line_hourly` | linha de produção × hora | `line_id`, `event_hour` | `spark/jobs/silver_to_gold.py` | idem |
| Gold | `gold/line_daily` | linha de produção × dia | `line_id`, `dt` | `spark/jobs/silver_to_gold.py` | idem |
| Gold | `gold/data_quality_daily` | dia | `dt` | `spark/jobs/silver_to_gold.py` | idem |
| Bronze (clima) | `bronze/weather_readings` | hora × dia (`AcmeTech BH`) | `observed_hour` | `integrations/weather_client.py` | sobrescrita idempotente da partição `dt` |
| Silver (clima) | `silver/weather_hourly` | hora × dia (`AcmeTech BH`) | `observed_hour` | `integrations/weather_client.py` | idem |
| Gold (clima) | `gold/weather_correlation_hourly` | linha × hora | `line_id`, `event_hour` | `spark/jobs/silver_to_gold.py` | sobrescrita dinâmica da partição `dt` |
| Gold (alertas) | `gold/sensor_alerts` | alerta emitido no streaming | `alert_id` | `streaming/stream_processor.py` | append por micro-lote `part-<batch>.parquet` |
| Gold (qualidade) | `gold/data_quality_runs` | dia × camada × regra | `dt`, `layer`, `check_name` | `quality/validations.py` / `quality_checks.py` | mesclar → deduplicar → sobrescrever `dt` |
| Quarentena (stream) | `quarantine/streaming_sensor_readings` | mensagem inválida no Kafka | `batch_id` | `streaming/stream_processor.py` | JSON Lines por micro-lote |

**Reprocessamento (backfill):** todo job aceita `--dates AAAA-MM-DD[,…]` e só
reescreve essas partições. Rodar de novo um dia produz exatamente o mesmo
conteúdo e não toca nos outros dias (`tests/test_spark_jobs.py` e
`scripts/smoke_test_e2.sh`, item 4).

**Garantias verificadas a cada execução** (`spark/jobs/quality_checks.py`):
`reading_id` único na Silver; Silver 100% enriquecida; soma de `n_readings` em
`sensor_hourly` e em `line_hourly` = linhas da Silver; soma de `n_machines` em
`line_daily` = linhas de `machine_daily`; uma linha por máquina e dia;
disponibilidade e completude em [0, 1]; taxa de reprovação ≤ 5%.

---

## Bronze — `bronze/sensor_readings`

Dado **bruto, mas válido no contrato** (`contracts/sensor_reading.v1|v2.schema.json`).
Nada é corrigido aqui: só se garante formato, tipos e identidade.

| Coluna | Tipo | Significado |
|---|---|---|
| `schema_version` | int | versão do contrato da leitura (1 ou 2) |
| `reading_id` | string | UUID da leitura; chave de deduplicação |
| `line_id`, `machine_id`, `sensor_id` | string | identificação como enviada pelo sensor |
| `sensor_type` | string | `temperature`, `vibration`, `pressure` ou `power` |
| `value` | double | valor como enviado |
| `unit` | string | unidade como enviada |
| `event_time` | timestamp (UTC) | instante da medição |
| `injected_anomaly`, `anomaly_type` | boolean, string | gabarito do simulador (nunca usado para detectar) |
| `ingested_at`, `source_file`, `batch_id` | timestamp, string, string | linhagem da ingestão |
| `dt` | date | partição |

## Silver — `silver/sensor_readings`

Leituras **confiáveis**: deduplicadas na Bronze inteira, conferidas com o
catálogo NoSQL, com unidade padronizada e enriquecidas. É a camada que a
Entrega 3 (detector de anomalias) vai consumir.

**Regras de entrada** (falhou → `quarantine/silver_sensor_readings`, com `dq_issue`):

| `dq_issue` | Regra |
|---|---|
| `unknown_sensor` | `sensor_id` não existe no catálogo |
| `catalog_mismatch` | `machine_id`, `line_id` ou `sensor_type` divergem do catálogo |
| `null_value` | `value` ausente |
| `invalid_value` | `value` NaN ou infinito |
| `unit_mismatch` | unidade sem conversão conhecida para a unidade do catálogo |
| `inactive_sensor` | sensor `faulty`/`removed` no catálogo |

**Padronização de unidades.** A unidade canônica de cada sensor é a do
catálogo (`celsius`, `mm_s`, `bar`, `kw`). A unidade recebida é normalizada
(caixa, espaços, grafias como `°C`, `mm/s`, `W`) e o valor é **convertido**:

| De | Para | Conversão |
|---|---|---|
| `fahrenheit` | `celsius` | (v − 32) × 5/9 |
| `kelvin` | `celsius` | v − 273,15 |
| `psi` | `bar` | v × 0,0689476 |
| `kpa` | `bar` | v × 0,01 |
| `mbar` | `bar` | v × 0,001 |
| `in_s` | `mm_s` | v × 25,4 |
| `w` | `kw` | v × 0,001 |

> Com o contrato atual (v1/v2), que só aceita as unidades canônicas, a
> conversão é um no-op na prática: a Bronze já recusa outras unidades. Ela
> existe para quando um contrato futuro (ou um fornecedor de sensor diferente)
> mandar outra unidade, e é coberta por `test_silver_padroniza_unidades`.

**Fora da faixa não é descartado.** Um valor anormal é justamente o que o
detector precisa ver; ele é sinalizado (`out_of_normal_range`, `alert_breach`)
e contado na Gold.

| Coluna | Tipo | Significado |
|---|---|---|
| `reading_id` | string | chave; única em toda a tabela |
| `schema_version` | int | versão do contrato de origem |
| `line_id`, `line_name` | string | linha de produção (nome vem do catálogo) |
| `machine_id`, `machine_model` | string | máquina (modelo vem do catálogo) |
| `sensor_id`, `sensor_type` | string | sensor |
| `value` | double | valor **na unidade canônica** |
| `unit` | string | unidade canônica (`celsius`, `mm_s`, `bar`, `kw`) |
| `raw_value`, `raw_unit` | double, string | valor e unidade como chegaram na Bronze |
| `unit_converted` | boolean | houve conversão de unidade |
| `event_time` | timestamp (UTC) | instante da medição |
| `event_hour` | timestamp (UTC) | `event_time` truncado na hora |
| `sampling_interval_s` | double | intervalo nominal de amostragem (catálogo) |
| `normal_min`, `normal_max` | double | faixa normal de operação (catálogo) |
| `alert_min`, `alert_max` | double | limiares de alerta (catálogo) |
| `out_of_normal_range` | boolean | `value` fora da faixa normal |
| `alert_breach` | boolean | `value` além do limiar de alerta |
| `injected_anomaly`, `anomaly_type` | boolean, string | gabarito do simulador (só para avaliar) |
| `batch_id`, `source_file`, `ingested_at` | string, string, timestamp | linhagem herdada da Bronze |
| `processed_at` | timestamp | quando o job da Silver rodou |
| `dt` | date | partição |

`quarantine/silver_sensor_readings`: `reading_id`, `sensor_id`, `machine_id`,
`line_id`, `sensor_type`, `unit` e `value` (como recebidos), `event_time`,
`dq_issue`, `batch_id`, `source_file`, `processed_at`, `dt`.

## Gold

Indicadores **prontos para consumo**: o dashboard lê só daqui.

### Disponibilidade

O dia é fatiado em janelas de **15 minutos**. Uma máquina está **disponível**
numa janela quando todos os seus sensores reportaram nela **e** nenhuma
leitura violou o limiar de alerta. O tempo planejado são as janelas em que a
planta reportou (alguma máquina enviou dado). Uma janela em que a máquina
ficou muda conta como **indisponível**: ela entra no denominador.

```
disponibilidade = janelas disponíveis / janelas planejadas
```

Assim a métrica pune as duas formas de parada que os dados permitem
observar: máquina sem dado (desligada, sensor ou rede fora) e máquina
operando além do limite de segurança.

### `gold/sensor_hourly` — sensor × hora

| Coluna | Tipo | Significado |
|---|---|---|
| `event_hour` | timestamp | início da hora (UTC) |
| `line_id`, `machine_id`, `sensor_id`, `sensor_type`, `unit` | string | identificação |
| `n_readings` | bigint | leituras na hora |
| `avg_value`, `min_value`, `max_value`, `stddev_value`, `p95_value` | double | estatísticas do valor |
| `n_out_of_normal`, `n_alert_breach` | bigint | leituras fora da faixa / além do alerta |
| `normal_min`, `normal_max`, `alert_min`, `alert_max` | double | referência do catálogo |
| `dt` | date | partição |

### `gold/machine_daily` — máquina × dia

| Coluna | Tipo | Significado |
|---|---|---|
| `machine_id`, `machine_model`, `line_id`, `line_name` | string | identificação |
| `n_readings`, `n_sensors` | bigint | volume e sensores ativos no dia |
| `expected_readings` | bigint | leituras esperadas pelo intervalo de amostragem, na janela observada |
| `completeness` | double | `n_readings / expected_readings` (≤ 1) |
| `planned_windows`, `available_windows` | bigint | janelas de 15 min planejadas / disponíveis |
| `availability` | double | `available_windows / planned_windows` |
| `n_out_of_normal`, `pct_out_of_normal` | bigint, double | fora da faixa normal |
| `n_alert_breach`, `pct_alert_breach` | bigint, double | além do limiar de alerta |
| `avg_temperature_c`, `max_temperature_c` | double | temperatura média e pico |
| `avg_vibration_mm_s`, `max_vibration_mm_s` | double | vibração média e pico |
| `avg_pressure_bar`, `avg_power_kw` | double | pressão e potência médias |
| `energy_kwh_est` | double | potência média × horas observadas |
| `window_start`, `window_end` | timestamp | primeira e última leitura da máquina no dia |
| `health_status` | string | `ok`, `atencao` ou `critico` (regras no README, seção 10) |
| `dt` | date | partição |

### `gold/line_hourly` — linha de produção × hora

| Coluna | Tipo | Significado |
|---|---|---|
| `line_id`, `line_name` | string | linha |
| `event_hour` | timestamp | início da hora (UTC) |
| `n_readings`, `n_machines_reporting` | bigint | volume e máquinas que reportaram |
| `availability` | double | fração das janelas máquina × 15 min disponíveis na hora |
| `n_out_of_normal`, `n_alert_breach` | bigint | fora da faixa / além do alerta |
| `avg_*`, `max_*` | double | média e pico de temperatura, vibração, pressão e potência |
| `dt` | date | partição |

### `gold/line_daily` — linha de produção × dia

| Coluna | Tipo | Significado |
|---|---|---|
| `line_id`, `line_name` | string | linha |
| `n_machines`, `n_readings` | bigint | máquinas e leituras |
| `availability` | double | média da disponibilidade das máquinas |
| `worst_machine_availability` | double | disponibilidade da pior máquina |
| `completeness` | double | média da completude das máquinas |
| `n_alert_breach`, `pct_out_of_normal` | bigint, double | alertas e fração fora da faixa |
| `energy_kwh_est` | double | soma da energia estimada |
| `max_temperature_c`, `max_vibration_mm_s` | double | picos do dia |
| `machines_critico`, `machines_atencao` | bigint | máquinas por status |
| `dt` | date | partição |

### `gold/data_quality_daily` — dia

| Coluna | Tipo | Significado |
|---|---|---|
| `silver_rows` | bigint | leituras aproveitadas na Silver |
| `rejected_rows` | bigint | leituras reprovadas na conformidade |
| `reject_reasons` | map<string, bigint> | contagem por `dq_issue` |
| `reject_rate` | double | `rejected_rows / (silver_rows + rejected_rows)` |
| `dt` | date | partição |

---

## Entrega 3 — Tópicos Kafka e novas tabelas

### Tópicos Kafka (`apache/kafka:3.9.0`, modo KRaft)

| Tópico | Partições | Chave | Contrato | Produtor → Consumidor |
|---|---|---|---|---|
| `sensor-readings` | 3 | `machine_id` (ou `invalid`) | `contracts/sensor_reading.v{1,2}.schema.json` | `streaming/producer.py` → `streaming/stream_processor.py` |
| `sensor-alerts` | 1 | `machine_id` | `contracts/sensor_alert.v1.schema.json` | `streaming/stream_processor.py` → consumidores/demo |
| `sensor-readings-dlq` | 1 | `dlq` | envelope `{batch_id, error, raw, quarantined_at}` | `streaming/stream_processor.py` |

### `bronze/weather_readings` e `silver/weather_hourly` — hora × dia

Contrato de entrada: `contracts/weather_reading.v1.schema.json`. Em falha da API
Open-Meteo, as 24 horas do dia são gravadas com `weather_status = "unavailable"` e
`error_reason` preenchido.

| Coluna | Tipo | Significado |
|---|---|---|
| `schema_version` | int32 | versão do contrato (`1`) |
| `plant` | string | nome da planta (`AcmeTech BH`) |
| `latitude`, `longitude` | double | coordenadas (`-19.92`, `-43.94`) |
| `observed_hour` | timestamp (UTC) | hora da observação |
| `weather_status` | string | `ok` ou `unavailable` |
| `temperature_c`, `relative_humidity_pct`, `precipitation_mm`, `wind_speed_kmh`, `weather_code` | double / int32 | variáveis meteorológicas (nulas se `unavailable`) |
| `source_url`, `error_reason` | string | linhagem da URL ou motivo da falha |
| `fetched_at` | timestamp (UTC) | instante da coleta |

### `gold/sensor_alerts` — alertas de streaming

| Coluna | Tipo | Significado |
|---|---|---|
| `schema_version` | int32 | versão (`1`) |
| `alert_id`, `reading_id` | string | UUID do alerta e da leitura gatilho |
| `rule`, `severity` | string | `spike` / `drift` / `stuck`; `warning` / `critical` |
| `line_id`, `machine_id`, `sensor_id`, `sensor_type`, `unit` | string | identificação |
| `value`, `baseline_mean`, `threshold_min`, `threshold_max` | double | valor medido e referências do catálogo |
| `event_time`, `detected_at`, `latency_ms` | timestamp / double | timestamps UTC e latência de detecção |
| `window_start`, `window_end`, `window_size`, `stddev_in_window`, `slope_in_window` | string / int32 / double | contexto da janela deslizante |
| `message` | string | descrição legível do alerta |

### `gold/weather_correlation_hourly` — linha × hora

Enriquece `gold/line_hourly` com `ambient_temperature_c`, `ambient_humidity_pct`,
`ambient_precipitation_mm`, `ambient_wind_kmh`, `weather_status` e `weather_error_reason`.

### `gold/data_quality_runs` — dia × camada × regra

Registro persistido de cada validação de qualidade (schema, faixa, completude e
reconciliação): `dt`, `layer`, `category`, `check_name`, `passed`, `total_records`,
`invalid_records`, `completeness`, `detail`, `checked_at`.
