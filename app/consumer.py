"""
Consumer — reads transactions, runs fraud detection,
routes to valid-events, fraud-events, or DLQ.
"""

import json
import logging
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
from pydantic import ValidationError

from .config import (
    CONSUMER_GROUP,
    KAFKA_BOOTSTRAP,
    TOPIC_DLQ,
    TOPIC_FRAUD,
    TOPIC_TRANSACTIONS,
    TOPIC_VALID,
)
from .fraud_detector import detect

logging.basicConfig(level=logging.INFO, format="%(asctime)s [consumer] %(message)s")
log = logging.getLogger("consumer")


def build_consumer() -> KafkaConsumer:
    while True:
        try:
            return KafkaConsumer(
                TOPIC_TRANSACTIONS,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id=CONSUMER_GROUP,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                key_deserializer=lambda k: k.decode("utf-8") if k else None,
            )
        except NoBrokersAvailable:
            log.info("Kafka not ready, retrying in 2s…")
            time.sleep(2)


def build_producer() -> KafkaProducer:
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: str(k).encode("utf-8") if k else None,
                acks="all",
            )
        except NoBrokersAvailable:
            log.info("Kafka not ready, retrying in 2s…")
            time.sleep(2)


def send_to_dlq(producer: KafkaProducer, msg, err: Exception):
    error_type    = type(err).__name__
    error_message = err.json() if isinstance(err, ValidationError) else str(err)

    dlq_payload = {
        "original_payload": msg.value,
        "error_type":       error_type,
        "error_message":    error_message,
        "source_topic":     msg.topic,
        "source_partition": msg.partition,
        "source_offset":    msg.offset,
        "message_key":      msg.key,
        "failed_at":        datetime.now(timezone.utc).isoformat(),
    }
    producer.send(TOPIC_DLQ, key=msg.key, value=dlq_payload)
    log.warning("→ DLQ  key=%s err=%s: %s", msg.key, error_type, error_message)


def send_fraud(producer: KafkaProducer, msg, tx, reason: str):
    fraud_payload = {
        **tx.model_dump(),
        "fraud_reason":    reason,
        "flagged_at":      datetime.now(timezone.utc).isoformat(),
        "source_offset":   msg.offset,
        "source_partition":msg.partition,
    }
    producer.send(TOPIC_FRAUD, key=msg.key, value=fraud_payload)
    log.warning("→ FRAUD key=%s reason=%s", msg.key, reason)


def main():
    consumer = build_consumer()
    producer = build_producer()

    log.info("Fraud detector started — reading %s", TOPIC_TRANSACTIONS)

    for msg in consumer:
        try:
            is_fraud, reason, tx = detect(msg.value)

            if is_fraud:
                send_fraud(producer, msg, tx, reason)
            else:
                producer.send(TOPIC_VALID, key=msg.key, value=tx.model_dump())
                log.info("→ VALID key=%s amount=%.2f %s",
                         msg.key, tx.amount, tx.currency)

        except ValidationError as e:
            send_to_dlq(producer, msg, e)

        except Exception as e:  # noqa: BLE001
            log.error("Unexpected error: %s", e)
            send_to_dlq(producer, msg, e)


if __name__ == "__main__":
    main()
