"""Baseline contracts and data quality thresholds for the lakehouse pipeline."""

from __future__ import annotations

EXPECTED_COLUMNS: tuple[str, ...] = (
    "order_id",
    "customer_id",
    "customer_name",
    "customer_tier",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "currency",
    "status",
    "order_ts",
    "updated_at",
)

REQUIRED_FIELDS: tuple[str, ...] = (
    "order_id",
    "customer_id",
    "customer_name",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "currency",
    "status",
    "order_ts",
    "updated_at",
)

ACCEPTED_STATUSES: frozenset[str] = frozenset({"pending", "completed", "refunded", "cancelled"})
ACCEPTED_TIERS: frozenset[str] = frozenset({"standard", "pro", "enterprise"})
ACCEPTED_CURRENCIES: frozenset[str] = frozenset({"USD", "CAD", "EUR"})

MAX_QUARANTINE_RATIO_WARN: float = 0.40
