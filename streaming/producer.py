"""Produtor Kafka da Entrega 3 — envia leituras de sensores com chave machine_id.

    python simulator/simulator.py --machines 6 --lines 2 --interval 1 --realtime | python streaming/producer.py

Garantias:
  * Chave da mensagem = machine_id (garante ordenação por máquina na partição).
  * Linhas inválidas (JSON quebrado ou sem machine_id) são enviadas com chave
    "invalid" para exercitar a validação e a quarentena/DLQ no consumidor.
  * acks=all e retries configurados no produtor Kafka.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Iterable, Protocol

from dotenv import load_dotenv

DEFAULT_TOPIC = "sensor-readings"


class MessageSink(Protocol):
    """Abstração mínima de produtor para permitir testes unitários sem broker."""

    def produce(self, topic: str, key: bytes, value: bytes) -> None: ...
    def flush(self, timeout: float = 10.0) -> int: ...


class ConfluentKafkaSink:
    """Wrapper sobre confluent_kafka.Producer com acks=all e retries."""

    def __init__(self, bootstrap_servers: str) -> None:
        from confluent_kafka import Producer

        self._delivery_errors: list[str] = []
        self._producer = Producer({
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "retries": 5,
            "linger.ms": 10,
            "client.id": "acmetech-sensor-producer",
        })

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self._delivery_errors.append(str(err))

    def produce(self, topic: str, key: bytes, value: bytes) -> None:
        self._producer.produce(topic, key=key, value=value, callback=self._on_delivery)
        self._producer.poll(0)

    def flush(self, timeout: float = 10.0) -> int:
        remaining = self._producer.flush(timeout)
        if self._delivery_errors:
            raise RuntimeError(f"falha na entrega Kafka: {self._delivery_errors[0]}")
        return remaining


def extract_partition_key(raw_line: str) -> str:
    """Extrai machine_id para particionar por máquina; fallback 'invalid'."""
    try:
        payload = json.loads(raw_line)
    except json.JSONDecodeError:
        return "invalid"
    if isinstance(payload, dict) and isinstance(payload.get("machine_id"), str) and payload["machine_id"]:
        return payload["machine_id"]
    return "invalid"


def publish_lines(
    lines: Iterable[str],
    sink: MessageSink,
    topic: str = DEFAULT_TOPIC,
    max_messages: int | None = None,
    flush_every: int = 50,
) -> dict[str, int]:
    """Publica linhas JSON no tópico Kafka usando machine_id como chave."""
    sent = 0
    invalid_keys = 0
    for raw in lines:
        text = raw.strip()
        if not text:
            continue
        key = extract_partition_key(text)
        if key == "invalid":
            invalid_keys += 1
        sink.produce(topic=topic, key=key.encode("utf-8"), value=text.encode("utf-8"))
        sent += 1
        if sent % flush_every == 0:
            sink.flush()
        if max_messages is not None and sent >= max_messages:
            break
    sink.flush()
    return {"sent": sent, "invalid_keys": invalid_keys}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bootstrap-servers",
                        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC_READINGS", DEFAULT_TOPIC))
    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--flush-every", type=int, default=24)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    load_dotenv()
    args = parse_args(argv)
    sink = ConfluentKafkaSink(args.bootstrap_servers)
    stats = publish_lines(
        sys.stdin,
        sink=sink,
        topic=args.topic,
        max_messages=args.max_messages,
        flush_every=args.flush_every,
    )
    print(f"produtor kafka ({args.topic}): {stats['sent']} mensagens enviadas "
          f"({stats['invalid_keys']} com chave 'invalid')")


if __name__ == "__main__":
    main()
