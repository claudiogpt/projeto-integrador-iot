# ADR-0009 — Detector de anomalias por regras de janela e limiares do catálogo

**Status:** aceito · **Entrega:** 3

## Contexto
O simulador injeta três tipos distintos de anomalia (`spike`, `drift`, `stuck`)
marcados no gabarito (`injected_anomaly`, `anomaly_type`). Uma regra simples de
limiar fixo não detecta `stuck` (o valor fica dentro da faixa normal) e só
detecta `drift` tardiamente. Além disso, o gabarito nunca pode ser usado como
entrada da detecção.

## Decisão
Implementar em `streaming/detector.py` um detector em três regras ordenadas,
alimentado exclusivamente pelas faixas `normal_range` (±3σ) e `alert_threshold`
(±4,5σ) carregadas do MongoDB (padrão de acesso P3):

1. **`stuck` (prioridade 1):** `>= 5` leituras consecutivas com valor idêntico
   na janela (`stddev == 0`).
2. **`drift` (prioridade 2):** subjanela recente de `>= 8` leituras com desvio
   médio absoluto `>= 1,4σ`, pelo menos 75% das leituras do mesmo lado da média
   e último ponto `>= 1,8σ` na mesma direção. Avaliar `drift` antes de `spike`
   evita que a cauda de uma deriva (>4,5σ) seja rotulada como pico.
3. **`spike` (prioridade 3):** leitura instantânea fora de `[alert_min, alert_max]`.

Todo alerta segue `contracts/sensor_alert.v1.schema.json` e é avaliado contra o
gabarito em `streaming/evaluate_detector.py` por tipo, leitura e episódio.

## Consequências
- Em 34.560 leituras simuladas (`seed=20260301`), o detector atingiu precisão
  global de **99,52%** (apenas 6 falsos positivos) e recall de episódio de
  **100% para `spike`**, **96,43% para `drift`** e **100% para `stuck`**.
- O recall por leitura de `drift` (63,83%) reflete o início gradual da rampa
  linear (primeiras leituras indistinguíveis do ruído normal ±1σ).

## Alternativas consideradas
| Opção | Por que não |
|---|---|
| Apenas limiar fixo (`alert_threshold`) | Zero detecção de `stuck` e atraso elevado em `drift` |
| Modelo ML supervisionado | Usaria implicitamente rótulos históricos e exigiria retreino se os perfis no catálogo mudarem |
| Limiares hardcoded no código | Viola o padrão do projeto (limiares vivem no MongoDB) |
