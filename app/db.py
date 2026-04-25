import threading
from contextlib import contextmanager

import psycopg2
import psycopg2.extras

from .config import DB_DSN

_lock = threading.Lock()

SCHEMA = """
CREATE TABLE IF NOT EXISTS fraud_events (
    id               SERIAL PRIMARY KEY,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    transaction_id   TEXT,
    user_id          TEXT,
    amount           NUMERIC(12,2),
    currency         TEXT,
    merchant         TEXT,
    country          TEXT,
    card_type        TEXT,
    card_last4       TEXT,
    ip_address       TEXT,
    fraud_reason     TEXT,
    flagged_at       TEXT,
    source_topic     TEXT,
    source_partition INTEGER,
    source_offset    INTEGER,
    status           TEXT NOT NULL DEFAULT 'pending',
    reviewed_at      TIMESTAMPTZ,
    notes            TEXT
);

CREATE TABLE IF NOT EXISTS dlq_messages (
    id               SERIAL PRIMARY KEY,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_topic     TEXT,
    source_partition INTEGER,
    source_offset    INTEGER,
    message_key      TEXT,
    payload          TEXT NOT NULL,
    error_type       TEXT,
    error_message    TEXT,
    attempts         INTEGER NOT NULL DEFAULT 1,
    status           TEXT NOT NULL DEFAULT 'pending',
    replayed_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_fraud_status  ON fraud_events(status);
CREATE INDEX IF NOT EXISTS idx_fraud_country ON fraud_events(country);
CREATE INDEX IF NOT EXISTS idx_dlq_status    ON dlq_messages(status);
"""


@contextmanager
def get_conn():
    conn = psycopg2.connect(DB_DSN)
    conn.autocommit = True
    try:
        yield conn
    finally:
        conn.close()


def init_db():
    with _lock, get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(SCHEMA)


# ── Fraud events ──────────────────────────────────────────────────────────────

def insert_fraud(record: dict) -> int:
    with _lock, get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO fraud_events
                  (transaction_id, user_id, amount, currency, merchant, country,
                   card_type, card_last4, ip_address, fraud_reason, flagged_at,
                   source_topic, source_partition, source_offset)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                RETURNING id
                """,
                (
                    record.get("transaction_id"),
                    record.get("user_id"),
                    record.get("amount"),
                    record.get("currency"),
                    record.get("merchant"),
                    record.get("country"),
                    record.get("card_type"),
                    record.get("card_last4"),
                    record.get("ip_address"),
                    record.get("fraud_reason"),
                    record.get("flagged_at"),
                    record.get("source_topic"),
                    record.get("source_partition"),
                    record.get("source_offset"),
                ),
            )
            return cur.fetchone()[0]


def list_fraud(status: str | None = None, limit: int = 200) -> list[dict]:
    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            if status:
                cur.execute(
                    "SELECT * FROM fraud_events WHERE status=%s ORDER BY id DESC LIMIT %s",
                    (status, limit),
                )
            else:
                cur.execute(
                    "SELECT * FROM fraud_events ORDER BY id DESC LIMIT %s", (limit,)
                )
            return [dict(r) for r in cur.fetchall()]


def get_fraud(event_id: int) -> dict | None:
    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT * FROM fraud_events WHERE id=%s", (event_id,))
            row = cur.fetchone()
            return dict(row) if row else None


def resolve_fraud(event_id: int, notes: str = ""):
    with _lock, get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE fraud_events SET status='resolved', reviewed_at=now(), notes=%s WHERE id=%s",
                (notes, event_id),
            )


def false_positive(event_id: int, notes: str = ""):
    with _lock, get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE fraud_events SET status='false_positive', reviewed_at=now(), notes=%s WHERE id=%s",
                (notes, event_id),
            )


def fraud_counts() -> dict:
    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT status, COUNT(*) AS n FROM fraud_events GROUP BY status")
            result = {"pending": 0, "resolved": 0, "false_positive": 0, "total": 0}
            for r in cur.fetchall():
                result[r["status"]] = r["n"]
                result["total"] += r["n"]
            return result


# ── DLQ messages ──────────────────────────────────────────────────────────────

def insert_dlq(record: dict) -> int:
    with _lock, get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dlq_messages
                  (source_topic, source_partition, source_offset,
                   message_key, payload, error_type, error_message, attempts)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                RETURNING id
                """,
                (
                    record.get("source_topic"),
                    record.get("source_partition"),
                    record.get("source_offset"),
                    record.get("message_key"),
                    record["payload"],
                    record.get("error_type"),
                    record.get("error_message"),
                    record.get("attempts", 1),
                ),
            )
            return cur.fetchone()[0]


def list_dlq(status: str | None = None, limit: int = 200) -> list[dict]:
    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            if status:
                cur.execute(
                    "SELECT * FROM dlq_messages WHERE status=%s ORDER BY id DESC LIMIT %s",
                    (status, limit),
                )
            else:
                cur.execute(
                    "SELECT * FROM dlq_messages ORDER BY id DESC LIMIT %s", (limit,)
                )
            return [dict(r) for r in cur.fetchall()]


def get_dlq(msg_id: int) -> dict | None:
    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT * FROM dlq_messages WHERE id=%s", (msg_id,))
            row = cur.fetchone()
            return dict(row) if row else None


def mark_replayed(msg_id: int):
    with _lock, get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE dlq_messages SET status='replayed', replayed_at=now(), attempts=attempts+1 WHERE id=%s",
                (msg_id,),
            )


def delete_dlq(msg_id: int):
    with _lock, get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM dlq_messages WHERE id=%s", (msg_id,))


def dlq_counts() -> dict:
    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT status, COUNT(*) AS n FROM dlq_messages GROUP BY status")
            result = {"pending": 0, "replayed": 0, "total": 0}
            for r in cur.fetchall():
                result[r["status"]] = r["n"]
                result["total"] += r["n"]
            return result
