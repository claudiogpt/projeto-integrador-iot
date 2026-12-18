# ADR-0010 — Integração externa com Open-Meteo e degradação graciosa

**Status:** aceito · **Entrega:** 3

## Contexto
A Entrega 3 exige enriquecimento com uma fonte externa via API, aplicando
*retry* com *backoff*, *rate limiting*, validação de schema e garantia de que
uma queda da API externa não derruba o pipeline nem o DAG do Airflow.

## Decisão
- Usar a API pública **Open-Meteo** (gratuita, sem chave) para as coordenadas
  da planta "AcmeTech BH" (Belo Horizonte: `-19.92, -43.94`), roteando
  automaticamente para `archive-api.open-meteo.com` em datas passadas e
  `api.open-meteo.com/v1/forecast` na data atual.
- Implementar em `integrations/weather_client.py`:
  - **Rate limiter:** *Token Bucket* thread-safe no lado do cliente (2 req/s,
    capacidade 4);
  - **Retry:** *backoff* exponencial (`0,5s * 2^tentativa`) + *jitter* aleatório
    para HTTP 429, 5xx e erros de rede/timeout (até 3 tentativas);
  - **Contrato:** validação por `contracts/weather_reading.v1.schema.json`;
  - **Degradação graciosa:** em falha persistente ou `--simulate-failure`,
    grava 24 registros horários com `weather_status="unavailable"` e
    `error_reason` preenchido, retornando código 0 para o Airflow;
  - **Join na Gold:** `silver_to_gold.py` enriquece `line_hourly` produzindo
    `gold/weather_correlation_hourly` quando `silver/weather_hourly` existe.

## Consequências
- Pipeline batch e dashboard continuam operando normalmente mesmo offline ou com
  a API indisponível (Passo 10 da demonstração).
- Sem segredos adicionais no `.env`; `WEATHER_API_BASE_URL` permite apontar
  para um mock local ou simular falhas de rede.

## Alternativas consideradas
| Opção | Por que não |
|---|---|
| OpenWeatherMap | Exige API key e tem limite mais restrito para histórico gratuito |
| Deixar a tarefa do Airflow falhar quando a API cai | Viola o requisito explícito de resiliência do barema |
