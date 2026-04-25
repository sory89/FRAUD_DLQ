"""
Producer — reads from the Fake Payment API and publishes
transactions to the Kafka 'transactions' topic.
"""

import json
import logging
import time

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from .config import KAFKA_BOOTSTRAP, PRODUCE_INTERVAL_SECONDS, TOPIC_TRANSACTIONS
from .fake_payment_api import generate_batch

logging.basicConfig(level=logging.INFO, format="%(asctime)s [producer] %(message)s")
log = logging.getLogger("producer")


def build_producer() -> KafkaProducer:
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: str(k).encode("utf-8") if k else None,
                linger_ms=50,
                acks="all",
            )
        except NoBrokersAvailable:
            log.info("Kafka not ready, retrying in 2s…")
            time.sleep(2)


def main():
    producer = build_producer()
    log.info("Producer started → topic=%s", TOPIC_TRANSACTIONS)

    while True:
        batch = generate_batch(n=5)
        for tx in batch:
            key = tx.get("transaction_id", "unknown")
            producer.send(TOPIC_TRANSACTIONS, key=key, value=tx)
            log.info("Sent tx_id=%s amount=%s %s",
                     tx.get("transaction_id", "?"),
                     tx.get("amount", "?"),
                     tx.get("currency", "?"))

        producer.flush()
        time.sleep(PRODUCE_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
