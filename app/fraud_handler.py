"""
Fraud Handler — consumes fraud-events and persists them to PostgreSQL.
"""

import json
import logging
import time

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from .config import KAFKA_BOOTSTRAP, TOPIC_FRAUD
from .db import init_db, insert_fraud

logging.basicConfig(level=logging.INFO, format="%(asctime)s [fraud-handler] %(message)s")
log = logging.getLogger("fraud-handler")


def build_consumer() -> KafkaConsumer:
    while True:
        try:
            return KafkaConsumer(
                TOPIC_FRAUD,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="fraud-handler",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                key_deserializer=lambda k: k.decode("utf-8") if k else None,
            )
        except NoBrokersAvailable:
            log.info("Kafka not ready, retrying in 2s…")
            time.sleep(2)


def main():
    init_db()
    consumer = build_consumer()
    log.info("Fraud handler started — listening on %s", TOPIC_FRAUD)

    for msg in consumer:
        try:
            record = msg.value
            row_id = insert_fraud(record)
            log.info(
                "Stored fraud event id=%s tx=%s reason=%s",
                row_id,
                record.get("transaction_id"),
                record.get("fraud_reason"),
            )
        except Exception as e:
            log.exception("Failed to store fraud event: %s", e)


if __name__ == "__main__":
    main()
