# ADR-0007 — Kafka em modo KRaft, tópicos e semântica at-least-once

**Status:** aceito · **Entrega:** 3

## Contexto
A Entrega 3 exige ingestão e processamento em tempo quase real com Apache Kafka,
particionamento por máquina, semântica de entrega explícita e validação de
contrato sem exceder o orçamento de ~6 GB de RAM do ambiente local.

## Decisão
- Usar **`apache/kafka:3.9.0` em modo KRaft** (sem ZooKeeper), com heap
  limitado a `-Xmx512m -Xms512m` e criação explícita de tópicos (`kafka-init`,
  `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`).
- Três tópicos explícitos:
  - `sensor-readings` (3 partições, chave = `machine_id`, garantindo ordem
    cronológica por máquina dentro da partição);
  - `sensor-alerts` (1 partição, chave = `machine_id`);
  - `sensor-readings-dlq` (1 partição, registros que violam o contrato).
- **Semântica de entrega:** *at-least-once* (`acks=all`, commit manual de
  offsets após persistência) combinada com **idempotência por `reading_id`** na
  gravação da Bronze (mesmo mecanismo ler-mesclar-sobrescrever do ADR-0003).
- **Validação de contrato:** reutilizar os JSON Schemas versionados de
  `contracts/` (`v1` e `v2`) diretamente no consumidor (`validate_raw_message`),
  em vez de subir um serviço dedicado de Schema Registry.

## Consequências
- Elimina ZooKeeper e Schema Registry dedicados, economizando ~1 GB de RAM.
- Um único contrato (`contracts/*.schema.json`) governa tanto o caminho batch
  quanto o streaming, com roteamento explícito de inválidos para DLQ + quarentena.
- Em caso de reentrega pelo Kafka (*at-least-once*), a Bronze não duplica
  leituras porque `reading_id` é chave de deduplicação; o detector pode emitir
  novo alerta se reprocessar a mesma mensagem fora do checkpoint.

## Alternativas consideradas
| Opção | Por que não |
|---|---|
| Kafka com ZooKeeper | Arquitetura legada, mais um contêiner e mais memória |
| Confluent Schema Registry separado | +500 MB de RAM e duplicação dos contratos já versionados em `contracts/` |
| Semântica *exactly-once* transacional (EOS) | Complexidade desnecessária quando o sink Bronze já é idempotente por `reading_id` |
