"""
Fraud Detection Rules Engine
Each rule returns (is_fraud: bool, reason: str).
"""

from pydantic import BaseModel, Field, ValidationError


class Transaction(BaseModel):
    transaction_id: str
    user_id:        str
    amount:         float = Field(gt=0)
    currency:       str   = Field(min_length=3, max_length=3)
    merchant:       str
    country:        str
    card_type:      str
    card_last4:     str
    ip_address:     str
    timestamp:      str


# ── Fraud rules ───────────────────────────────────────────────────────────────

def _rule_high_amount(tx: Transaction) -> tuple[bool, str]:
    if tx.amount > 9_000:
        return True, f"Amount {tx.amount} exceeds threshold 9000"
    return False, ""


def _rule_high_risk_country(tx: Transaction) -> tuple[bool, str]:
    HIGH_RISK = {"NG", "CN", "BR"}
    if tx.country in HIGH_RISK and tx.amount > 500:
        return True, f"High-risk country {tx.country} with amount {tx.amount}"
    return False, ""


def _rule_suspicious_ip(tx: Transaction) -> tuple[bool, str]:
    # Simulate: IPs starting with 185.x are flagged
    if tx.ip_address.startswith("185."):
        return True, f"Suspicious IP range: {tx.ip_address}"
    return False, ""


def _rule_amex_large(tx: Transaction) -> tuple[bool, str]:
    if tx.card_type == "amex" and tx.amount > 5_000:
        return True, f"Amex card with large amount {tx.amount}"
    return False, ""


RULES = [
    _rule_high_amount,
    _rule_high_risk_country,
    _rule_suspicious_ip,
    _rule_amex_large,
]


def detect(record: dict) -> tuple[bool, str, Transaction | None]:
    """
    Returns (is_fraud, reason, validated_transaction).
    Raises ValidationError if schema is invalid → goes to DLQ.
    """
    tx = Transaction(**record)   # raises ValidationError if invalid

    for rule in RULES:
        fraud, reason = rule(tx)
        if fraud:
            return True, reason, tx

    return False, "", tx
