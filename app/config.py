import os

# ── Kafka ─────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP: str = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC_TRANSACTIONS: str = os.getenv("TOPIC_TRANSACTIONS", "transactions")
TOPIC_VALID:        str = os.getenv("TOPIC_VALID",        "valid-events")
TOPIC_FRAUD:        str = os.getenv("TOPIC_FRAUD",        "fraud-events")
TOPIC_DLQ:          str = os.getenv("TOPIC_DLQ",          "dead-letter-queue")

# ── Consumer ──────────────────────────────────────────────────────────────────
CONSUMER_GROUP: str   = os.getenv("CONSUMER_GROUP", "fraud-detector")
FRAUD_RATE:     float = float(os.getenv("FRAUD_RATE", "0.15"))

# ── Producer ──────────────────────────────────────────────────────────────────
PRODUCE_INTERVAL_SECONDS: float = float(os.getenv("PRODUCE_INTERVAL_SECONDS", "2"))

# ── PostgreSQL ────────────────────────────────────────────────────────────────
DB_DSN: str = os.getenv(
    "DB_DSN",
    "host=postgres port=5432 dbname=fraud user=fraud password=fraud",
)
