"""Data contracts for the Northstar event stream.

One contract per event type: the Silver table it lands in, its typed payload columns,
and which of those columns must be present for a record to be valid.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Contract:
    event_type: str
    table: str
    columns: tuple[tuple[str, str], ...]  # (name, Spark SQL type)
    required: tuple[str, ...]

    @property
    def field_names(self) -> tuple[str, ...]:
        return tuple(name for name, _ in self.columns)

    @property
    def ddl(self) -> str:
        return ", ".join(f"{name} {dtype}" for name, dtype in self.columns)


CONTRACTS: dict[str, Contract] = {
    c.event_type: c
    for c in (
        Contract(
            "order_placed",
            "orders",
            (
                ("order_id", "STRING"),
                ("customer_id", "STRING"),
                ("product_id", "STRING"),
                ("category", "STRING"),
                ("quantity", "INT"),
                ("unit_price", "DOUBLE"),
                ("amount", "DOUBLE"),
                ("currency", "STRING"),
                ("region", "STRING"),
                ("city", "STRING"),
            ),
            ("order_id", "customer_id", "product_id", "quantity", "amount"),
        ),
        Contract(
            "payment",
            "payments",
            (
                ("payment_id", "STRING"),
                ("order_id", "STRING"),
                ("amount", "DOUBLE"),
                ("method", "STRING"),
                ("status", "STRING"),
            ),
            ("payment_id", "order_id", "amount", "status"),
        ),
        Contract(
            "click",
            "clicks",
            (
                ("session_id", "STRING"),
                ("customer_id", "STRING"),
                ("product_id", "STRING"),
                ("action", "STRING"),
                ("region", "STRING"),
            ),
            ("customer_id", "product_id", "action"),
        ),
        Contract(
            "inventory_adjusted",
            "inventory",
            (
                ("product_id", "STRING"),
                ("delta", "INT"),
                ("on_hand", "INT"),
                ("reason", "STRING"),
            ),
            ("product_id", "on_hand"),
        ),
        Contract(
            "return_requested",
            "returns",
            (
                ("return_id", "STRING"),
                ("order_id", "STRING"),
                ("product_id", "STRING"),
                ("quantity", "INT"),
                ("reason", "STRING"),
            ),
            ("return_id", "order_id"),
        ),
        Contract(
            "customer_updated",
            "customers",
            (
                ("customer_id", "STRING"),
                ("region", "STRING"),
                ("city", "STRING"),
                ("address_version", "INT"),
            ),
            ("customer_id", "address_version"),
        ),
    )
}

EVENT_TYPES: tuple[str, ...] = tuple(CONTRACTS)
SUPPORTED_SCHEMA_VERSIONS: tuple[int, ...] = (1, 2)

# Columns every Silver table carries in addition to its contract columns.
SILVER_METADATA_COLUMNS: tuple[tuple[str, str], ...] = (
    ("event_id", "STRING"),
    ("schema_version", "INT"),
    ("event_time", "TIMESTAMP"),
    ("emitted_at", "TIMESTAMP"),
    ("kafka_topic", "STRING"),
    ("kafka_partition", "INT"),
    ("kafka_offset", "BIGINT"),
    ("ingested_at", "TIMESTAMP"),
)


class DLQReason:
    UNPARSEABLE_JSON = "unparseable_json"
    MISSING_EVENT_ID = "missing_event_id"
    UNKNOWN_EVENT_TYPE = "unknown_event_type"
    UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"
    INVALID_EVENT_TIME = "invalid_event_time"
    PAYLOAD_NOT_OBJECT = "payload_not_object"
    MISSING_REQUIRED_FIELD = "missing_required_field"
