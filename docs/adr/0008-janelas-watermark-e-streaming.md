# ADR-0008 — Janelas deslizantes, watermark e motor de streaming

**Status:** aceito · **Entrega:** 3

## Contexto
O detector precisa identificar não apenas picos isolados (`spike`), mas também
deriva lenta (`drift`) e sensor travado (`stuck`), que só são observáveis ao
longo de múltiplas leituras consecutivas do mesmo sensor. Além disso, leituras
podem chegar atrasadas ou fora de ordem em relação ao `event_time`.

## Decisão
- Usar **`event_time`** (instante da medição no sensor) como tempo de evento,
  nunca o relógio de ingestão.
- **Watermark de 120 s** (`--watermark-seconds 120`): leituras dentro da janela
  de atraso são reordenadas cronologicamente no buffer do sensor; leituras
  com atraso superior a 120 s em relação ao maior `event_time` observado são
  descartadas do estado e contabilizadas em `late_dropped`.
- **Janela deslizante** por `sensor_id` (padrão de 12 leituras no detector, e
  `window(event_time, "10 minutes", "1 minute")` no caminho Spark Structured
  Streaming em `build_spark_windowed_stream`).
- Manter dois motores sobre a mesma função pura (`process_batch_records`):
  `--engine spark` (Spark Structured Streaming) e `--engine python` (consumidor
  leve via `confluent-kafka`, padrão no `docker-compose.yml` para baixo uso de RAM).

## Consequências
- Janela deslizante captura `drift` e `stuck` independentemente de a anomalia
  cruzar a fronteira fixa de uma janela *tumbling*.
- O mesmo código de validação, detecção e escrita idempotente é testado em
  `pytest` sem subir Spark ou Kafka.
- A janela baseada em contagem (12 leituras) adapta-se automaticamente tanto a
  `interval=1s` (demo ao vivo) quanto a `interval=60s` (simulação de 24 h).

## Alternativas consideradas
| Opção | Por que não |
|---|---|
| Janela *tumbling* fixa | Uma deriva ou travamento dividido na borda da janela atrasaria ou perderia a detecção |
| Apenas Spark Structured Streaming no Compose | Exigiria ~768 MB–1 GB extras de JVM contínua no contêiner ao lado do Airflow e Kafka |
| Processamento sem watermark | Eventos muito atrasados corromperiam o histórico recente da janela deslizante |
