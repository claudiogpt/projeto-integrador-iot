# Entrega 3 — briefing para quem vai implementar (com ou sem IA)

Leia antes: [AGENTS.md](../AGENTS.md) (padrões do projeto), o
[README](../README.md), [docs/camadas.md](camadas.md) (contrato das camadas)
e os ADRs em [docs/adr/](adr/).

Os documentos do professor (enunciado, barema, modelo de relatório e roteiro
da demo) **não estão no repositório**: peça os PDFs ao grupo e anexe-os à
conversa com a IA. Este briefing resume o que eles pedem, mas a palavra final
é dos PDFs.

---

## 1. Onde o projeto está

| Entrega | Situação | Tag |
|---|---|---|
| 1 — Fundação | entregue: infra, simulador, catálogo MongoDB, Bronze idempotente | `entrega-1` |
| 2 — Pipeline | entregue: Spark Bronze → Silver → Gold, DAG Airflow, dashboard | `entrega-2` |
| 3 — Integração final | **a fazer** (este briefing) | `entrega-3` |

O que já existe e a Entrega 3 deve **reaproveitar**, não refazer:

- **Simulador** (`simulator/simulator.py`): já tem `--realtime` (dorme entre as
  rodadas), `--anomaly-rate`, `--invalid-rate`, `--seed`, e escreve JSON Lines
  em stdout. Anomalias são episódios com estado: `spike` (1–3 leituras),
  `drift` (20–60, rampa até 4–9σ) e `stuck` (15–40, valor repetido idêntico).
  Cada leitura anômala traz o gabarito `injected_anomaly`/`anomaly_type`.
- **Contrato** (`contracts/sensor_reading.v2.schema.json`) e o validador da
  ingestão (`ingest/ingest_bronze.py: load_validators/read_readings`).
- **Catálogo** com faixa normal (±3σ) e limiar de alerta (±4,5σ) por sensor
  (`catalog/seed_catalog.py`); padrão de acesso P3 em `docs/modelagem_nosql.md`
  ("tabela de limiares carregada na subida") foi pensado para o detector.
- **Validações por camada que já existem** (contam para "testes de qualidade"):
  contrato JSON na entrada da Bronze → quarentena; conformidade com o catálogo
  na entrada da Silver → quarentena com `dq_issue`; `quality_checks.py` na Gold.
- **Indicadores de qualidade** em `gold/data_quality_daily` e no dashboard.

## 2. O que a Entrega 3 exige (barema, 20 pts)

| Critério | Pts | Evidência de nível pleno (barema) |
|---|---|---|
| Pipeline de streaming | 4,0 | tópicos Kafka **com chave por máquina**; janelas adequadas e **justificadas** (tamanho, tipo, tratamento de atrasos) |
| Alertas de anomalias | 3,0 | regra de detecção explicada; alerta em tempo quase real; **acerto medido contra o gabarito** do simulador |
| Integração por API | 3,0 | cliente com **retry/backoff, rate limiting e validação de schema**; **falha da API não derruba o pipeline** |
| Testes de qualidade | 3,0 | validações de **schema, faixa e completude na entrada das camadas**, com **resultado registrado** |
| Relatório técnico | 3,0 | segue o modelo (PDF, 6–10 páginas); trade-offs justificados; limitações reconhecidas |
| Demonstração ao vivo | 3,0 | segue o roteiro; ponta a ponta no tempo; **todos os integrantes participam** |
| Reprodução do zero | 1,0 | plataforma completa sobe do zero seguindo o README |

Checklist de submissão: tag `entrega-3`; streaming com Kafka e janelas; alertas
funcionando; cliente da API com retry/backoff e rate limiting; validações na
entrada das camadas; relatório (PDF); roteiro da demo preenchido (PDF); vídeo
de plano B (recomendado); tudo sobe do zero pelo README.

Lembrete do enunciado: a Entrega 3 integra **todo** o conjunto (é cumulativa),
e a versão da apresentação final (Semana 20) deve incorporar o que for
aprofundado em aula.

## 3. Arquitetura sugerida

É uma sugestão coerente com o que já existe. Mudanças são livres, desde que
justificadas num ADR.

```
simulator --realtime ─▶ producer ─▶ Kafka: sensor-readings (key = machine_id)
                                        │
                          Spark Structured Streaming (ou Kafka Streams/Flink)
                           ├─ valida contrato → inválidos: tópico/quarentena
                           ├─ janelas por máquina/sensor + watermark
                           ├─ detector (limiares do catálogo + regras de janela)
                           │      └─▶ Kafka: sensor-alerts  + log + (webhook)
                           └─ grava Bronze (idempotente por reading_id)
API de clima ─▶ cliente resiliente ─▶ Bronze/Silver de clima ─▶ join na Gold
Airflow: DAG diário existente + tarefa de clima + avaliação do detector
```

**Kafka.** Uma imagem oficial com tag fixa, modo **KRaft** (sem ZooKeeper),
heap limitado. Tópico `sensor-readings` com chave `machine_id` (garante ordem
por máquina dentro da partição) e `sensor-alerts` para os alertas. Schema
Registry é sugerido no enunciado; validar com os JSON Schemas de `contracts/`
é uma alternativa aceitável **se justificada** em ADR. Registre a semântica de
entrega escolhida (at-least-once + idempotência por `reading_id` é o caminho
natural aqui) — o modelo de relatório pede isso explicitamente.

**Janelas.** O relatório precisa justificar tamanho, tipo e atraso:
- `event_time` como tempo do evento, com **watermark** (atrasos tolerados e
  o que acontece depois dele);
- janela **deslizante** ou de sessão por sensor para detectar `drift` e
  `stuck`, que só aparecem olhando várias leituras;
- regra por leitura (sem janela) basta para `spike`.

**Detector — o ponto crítico da nota.** Cada tipo de anomalia exige uma regra:
| Tipo | Por que um limiar simples não basta | Regra possível |
|---|---|---|
| `spike` | pega bem: valor salta 4–9σ | `value` fora de `alert_threshold` do catálogo |
| `drift` | começa dentro da faixa e cresce devagar | média móvel / inclinação da janela além de k·σ |
| `stuck` | valor **dentro** da faixa, só que idêntico | desvio-padrão ≈ 0 (ou N leituras iguais) na janela |

Meça o acerto contra o gabarito (`injected_anomaly`, `anomaly_type`): matriz
de confusão, precisão e recall **por tipo**, por leitura e por episódio, e a
latência do alerta (tempo do evento → alerta emitido). Isso vai para o
relatório (seção 5.2) e é o que o barema chama de "acerto medido".

**API externa.** Sugestão: **Open-Meteo**, gratuita e sem chave. Coordenadas
da planta (catálogo: "AcmeTech BH", Belo Horizonte): lat −19,92, lon −43,94.
Para datas passadas (as simuladas, ex. 2026-03-01) use a API de histórico.
Requisitos a cumprir e demonstrar:
- retry com backoff exponencial e *jitter*, limite de tentativas;
- rate limiting do lado do cliente (ex.: *token bucket*);
- validação da resposta com um JSON Schema novo em `contracts/`;
- **falha da API não derruba nada**: o dado segue sem clima, marcado
  (ex.: `weather_status = "unavailable"`), e o motivo é registrado;
- modo de "falha simulada" para a demo (passo 10 do roteiro), ex.: uma
  variável que aponta para um host inválido.

**Testes de qualidade.** Já há validação na entrada da Bronze (contrato) e da
Silver (catálogo). Falta, segundo o barema:
- **completude** e **faixa** explícitas na entrada das camadas, também no
  caminho de streaming;
- **resultado registrado** de cada execução (tabela/arquivo de resultados de
  validação, não só log) e visível no dashboard;
- testes unitários (pytest) para o detector, o cliente da API (com servidor
  falso, simulando 429/500/timeout) e as validações.

**Demo.** O roteiro tem 12 passos e o 9 é o clímax: "anomalia injetada ao
vivo → alerta emitido". Combine um jeito determinístico de disparar uma
anomalia (ex.: um parâmetro novo do simulador que força um episódio numa
máquina escolhida) e mostre o alerta chegando. Todos os integrantes conduzem
pelo menos um passo. A plataforma tem de estar no ar antes do horário.

## 4. Divisão de trabalho e integridade

- Cada integrante commita com a **própria identidade**; o histórico é usado
  para individualizar a nota. A IA entra só como coautor no rodapé.
- Branch por tema (`entrega-3/streaming`, `entrega-3/api-clima`…), PR para
  `main`, revisão do outro integrante antes do merge.
- Uso de IA declarado na seção 10 do relatório (as Entregas 1 e 2 também
  foram feitas com apoio de IA; a declaração deve cobrir o projeto todo).
- A seção 9 do relatório (contribuição dos integrantes) deve refletir o que
  cada um fez de fato, coerente com os commits.

## 5. Prompt para começar a sessão com a IA

Copie o bloco abaixo como primeira mensagem, **depois** de clonar o
repositório e com os 4 PDFs do professor anexados.

```text
Você vai me ajudar a implementar a Entrega 3 do Projeto Integrador
(Plataforma de Dados para IoT Industrial, Integração de Dados II, PUC Minas).
O repositório já tem as Entregas 1 e 2 prontas e entregues (tags entrega-1 e
entrega-2). Anexei os 4 documentos do professor: enunciado, barema, modelo de
relatório e roteiro da demonstração. Eles são a referência final.

Antes de escrever qualquer código:
1. Leia AGENTS.md, docs/entrega3_briefing.md, README.md, docs/camadas.md,
   docs/modelagem_nosql.md e os ADRs em docs/adr/. Leia também
   simulator/simulator.py, ingest/ingest_bronze.py, catalog/seed_catalog.py,
   spark/common.py, os jobs em spark/jobs/ e o DAG em airflow/dags/.
2. Rode os testes (pytest) e, se o Docker estiver disponível, suba a
   plataforma e rode scripts/smoke_test.sh e scripts/smoke_test_e2.sh, para
   confirmar que o ponto de partida funciona.
3. Me apresente um plano da Entrega 3 organizado pelos critérios do barema
   (streaming, alertas, API, testes de qualidade, relatório, demo, reprodução),
   com: arquivos novos e alterados, serviços novos no docker-compose (com
   versões fixadas), ADRs que serão escritos e como cada critério será
   evidenciado. Aponte riscos e dúvidas. Espere minha aprovação.

Regras para todo o trabalho:
- Siga os padrões do AGENTS.md: idempotência, contratos explícitos em
  contracts/, quarentena com motivo, limiares vindos do catálogo, gabarito
  (injected_anomaly/anomaly_type) usado SÓ para avaliar o detector, nunca
  para detectar, configuração por variáveis de ambiente, versões fixadas,
  português nos textos e docstrings.
- Reaproveite o que existe (simulador, validadores, catálogo, Spark, Airflow,
  dashboard). Não reescreva as Entregas 1 e 2; se precisar mudar algo
  delas, explique o motivo antes.
- Trabalhe em partes pequenas, uma por vez, cada uma com testes unitários e
  verificação real (rode de verdade, não suponha). Nunca invente saídas: tudo
  o que for para o README deve vir de execução real.
- A cada decisão de arquitetura relevante (tecnologia de streaming, janelas,
  semântica de entrega no Kafka, regra do detector, API escolhida), escreva
  um ADR em docs/adr/ no mesmo formato dos existentes.
- Atualize docs/camadas.md com toda tabela ou tópico novo, e o README com
  seções novas no mesmo estilo (comando + saída real), mantendo a seção de
  submissão e os smoke tests.
- Ao final de cada parte: pytest passando, os smoke tests das Entregas 1 e 2
  ainda passando, e um smoke test novo (scripts/smoke_test_e3.sh) cobrindo o
  que for da Entrega 3.
- Os commits são meus: use minha identidade do git e mensagens em português
  no padrão "Entrega 3 — <o que mudou>"; você entra só como coautor no rodapé.
- Me explique cada parte o suficiente para eu defendê-la na demonstração: o
  enunciado exige que o grupo compreenda e saiba defender todo o código.
```

## 6. Para a sessão de IA lembrar ao longo do trabalho

- Medir o detector contra o gabarito **por tipo** de anomalia; `stuck` não é
  pego por limiar e vai derrubar o recall se for ignorado.
- Guardar números reais para o relatório: volume processado, tempo do DAG,
  latência do alerta, precisão/recall, taxa de reprovação por camada.
- Gravar o vídeo de plano B da demo assim que o fluxo ponta a ponta funcionar.
- O relatório (6–10 páginas, PDF) segue **exatamente** as seções do modelo;
  ADRs e `docs/camadas.md` já cobrem boa parte das seções 3 e 4.
