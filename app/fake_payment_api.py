"""
Fake Payment API
Generates realistic payment transactions with occasional anomalies.
"""

import random
import uuid
from datetime import datetime, timezone

MERCHANTS = [
    "Amazon", "Netflix", "Uber", "Airbnb", "Apple Store",
    "Spotify", "Steam", "PayPal", "Stripe", "Shopify",
]

COUNTRIES = ["FR", "US", "GB", "DE", "ES", "IT", "JP", "CN", "BR", "NG"]

CURRENCIES = ["EUR", "USD", "GBP", "JPY"]

CARD_TYPES = ["visa", "mastercard", "amex", "discover"]


def generate_transaction() -> dict:
    """Generate a single fake payment transaction."""
    amount = round(random.uniform(1.0, 9999.0), 2)

    # Inject anomalies to trigger fraud detection
    roll = random.random()

    if roll < 0.05:
        # Extremely high amount
        amount = round(random.uniform(10_000, 99_999), 2)

    if roll < 0.03:
        # Missing required field (will go to DLQ)
        return {
            "transaction_id": str(uuid.uuid4()),
            "amount": amount,
            # "currency" intentionally missing
            "merchant": random.choice(MERCHANTS),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id":        f"user_{random.randint(1000, 9999)}",
        "amount":         amount,
        "currency":       random.choice(CURRENCIES),
        "merchant":       random.choice(MERCHANTS),
        "country":        random.choice(COUNTRIES),
        "card_type":      random.choice(CARD_TYPES),
        "card_last4":     str(random.randint(1000, 9999)),
        "ip_address":     f"{random.randint(1,254)}.{random.randint(0,254)}.{random.randint(0,254)}.{random.randint(1,254)}",
        "timestamp":      datetime.now(timezone.utc).isoformat(),
    }


def generate_batch(n: int = 5) -> list[dict]:
    return [generate_transaction() for _ in range(n)]
