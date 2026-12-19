"""Seeded simulator for the Northstar Commerce event stream.

Time is simulated, not wall-clock: each event advances a virtual clock by an exponential
inter-arrival gap. That keeps runs fast, repeatable and independent of the machine.
"""

from __future__ import annotations

import random
import uuid
from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from commercepulse.generator.catalog import CITIES, Catalog, Customer, Product
from commercepulse.generator.faults import FaultConfig

Event = dict[str, Any]

EVENT_TYPES: tuple[str, ...] = (
    "click",
    "order_placed",
    "payment",
    "inventory_adjusted",
    "return_requested",
    "customer_updated",
)

# Base weights for what the next "organic" action is. Payments are not drawn here:
# every order is followed by exactly one payment.
_ACTION_WEIGHTS: dict[str, float] = {
    "click": 0.70,
    "order_attempt": 0.20,
    "inventory_adjusted": 0.04,
    "return_requested": 0.04,
    "customer_updated": 0.02,
}


@dataclass(frozen=True)
class SimulatorConfig:
    seed: int = 42
    start: datetime = field(default_factory=lambda: datetime(2026, 12, 1, tzinfo=timezone.utc))
    events_per_second: float = 50.0
    n_products: int = 200
    n_customers: int = 5_000
    starting_stock: int = 500
    payment_failure_rate: float = 0.04
    faults: FaultConfig = field(default_factory=FaultConfig)

    def __post_init__(self) -> None:
        if self.events_per_second <= 0:
            raise ValueError("events_per_second must be positive")
        if self.start.tzinfo is None:
            raise ValueError("start must be timezone-aware")


class Simulator:
    """Produces an ordered stream of event envelopes.

    Envelope fields: event_id, event_type, schema_version, event_time, emitted_at, key, payload.
    `event_time` is when it happened; `emitted_at` is when it was sent. Late events have an
    event_time older than emitted_at, which is what streaming watermarks must handle.
    """

    def __init__(self, config: SimulatorConfig | None = None) -> None:
        self.config = config or SimulatorConfig()
        self._rng = random.Random(self.config.seed)
        self.catalog = Catalog.build(
            self._rng,
            n_products=self.config.n_products,
            n_customers=self.config.n_customers,
            starting_stock=self.config.starting_stock,
        )
        self._clock = self.config.start
        self._recent_orders: deque[Event] = deque(maxlen=2_000)
        self._pending: deque[Event] = deque()

    # ------------------------------------------------------------------ public API
    @property
    def clock(self) -> datetime:
        return self._clock

    def events(self, n: int) -> Iterator[Event]:
        """Yield `n` emitted records (duplicates and malformed records included)."""
        emitted = 0
        while emitted < n:
            for record in self._next_records():
                yield record
                emitted += 1
                if emitted >= n:
                    return

    # ------------------------------------------------------------------ internals
    def _uuid(self) -> str:
        return str(uuid.UUID(int=self._rng.getrandbits(128), version=4))

    def _tick(self) -> None:
        gap = self._rng.expovariate(self.config.events_per_second)
        self._clock += timedelta(seconds=gap)

    def _next_records(self) -> list[Event]:
        if self._pending:
            event = self._pending.popleft()
        else:
            self._tick()
            event = self._organic_event()
        return self._apply_delivery_faults(event)

    def _apply_delivery_faults(self, event: Event) -> list[Event]:
        faults = self.config.faults
        rng = self._rng
        emitted_at = self._clock
        event = dict(event)
        event["emitted_at"] = emitted_at.isoformat()

        if faults.late_rate and rng.random() < faults.late_rate:
            late_time = datetime.fromisoformat(event["event_time"]) - timedelta(
                seconds=faults.late_by_seconds
            )
            event["event_time"] = late_time.isoformat()

        if faults.malformed_rate and rng.random() < faults.malformed_rate:
            return [self._corrupt(event)]

        records = [event]
        if faults.duplicate_rate and rng.random() < faults.duplicate_rate:
            records.append(dict(event))
        return records

    def _corrupt(self, event: Event) -> Event:
        broken = dict(event)
        mode = self._rng.choice(("drop_time", "bad_time", "bad_payload"))
        if mode == "drop_time":
            broken.pop("event_time", None)
        elif mode == "bad_time":
            broken["event_time"] = "not-a-timestamp"
        else:
            broken["payload"] = "<<truncated>>"
        return broken

    def _envelope(self, event_type: str, key: str, payload: dict[str, Any]) -> Event:
        version = 1
        if event_type == "order_placed" and self.config.faults.drift_active(self._clock):
            payload["coupon_code"] = self._rng.choice((None, "WINTER10", "FIRST50"))
            version = 2
        return {
            "event_id": self._uuid(),
            "event_type": event_type,
            "schema_version": version,
            "event_time": self._clock.isoformat(),
            "key": key,
            "payload": payload,
        }

    def _organic_event(self) -> Event:
        actions = list(_ACTION_WEIGHTS)
        action = self._rng.choices(actions, weights=list(_ACTION_WEIGHTS.values()))[0]
        if action == "order_attempt":
            return self._order_or_click()
        if action == "inventory_adjusted":
            return self._restock()
        if action == "return_requested" and self._recent_orders:
            return self._return()
        if action == "customer_updated":
            return self._customer_update()
        return self._click(self._customer(), self._product(), "view")

    def _customer(self) -> Customer:
        return self._rng.choice(self.catalog.customers)

    def _product(self) -> Product:
        return self._rng.choice(self.catalog.products)

    def _click(self, customer: Customer, product: Product, action: str) -> Event:
        return self._envelope(
            "click",
            customer.customer_id,
            {
                "session_id": self._uuid(),
                "customer_id": customer.customer_id,
                "product_id": product.product_id,
                "action": action,
                "region": customer.region,
            },
        )

    def _order_or_click(self) -> Event:
        customer = self._customer()
        product = self._product()
        faults = self.config.faults

        if faults.is_stocked_out(product.product_id, self._clock):
            self.catalog.stock[product.product_id] = 0
        if self.catalog.stock[product.product_id] <= 0:
            return self._click(customer, product, "out_of_stock")
        if self._rng.random() >= faults.drop_factor(customer.region, self._clock):
            return self._click(customer, product, "abandoned_cart")

        quantity = min(self._rng.randint(1, 3), self.catalog.stock[product.product_id])
        self.catalog.stock[product.product_id] -= quantity
        order_id = f"O{self._rng.getrandbits(48):012x}"
        amount = round(product.unit_price * quantity, 2)
        order = self._envelope(
            "order_placed",
            order_id,
            {
                "order_id": order_id,
                "customer_id": customer.customer_id,
                "product_id": product.product_id,
                "category": product.category,
                "quantity": quantity,
                "unit_price": product.unit_price,
                "amount": amount,
                "currency": "INR",
                "region": customer.region,
                "city": customer.city,
            },
        )
        self._recent_orders.append(order)
        failed = self._rng.random() < self.config.payment_failure_rate
        self._pending.append(
            self._envelope(
                "payment",
                order_id,
                {
                    "payment_id": self._uuid(),
                    "order_id": order_id,
                    "amount": amount,
                    "method": self._rng.choice(("upi", "card", "cod", "wallet")),
                    "status": "failed" if failed else "captured",
                },
            )
        )
        return order

    def _restock(self) -> Event:
        product = self._product()
        if self.config.faults.is_stocked_out(product.product_id, self._clock):
            delta = 0
        else:
            delta = self._rng.randint(20, 120)
        self.catalog.stock[product.product_id] += delta
        return self._envelope(
            "inventory_adjusted",
            product.product_id,
            {
                "product_id": product.product_id,
                "delta": delta,
                "on_hand": self.catalog.stock[product.product_id],
                "reason": "restock",
            },
        )

    def _return(self) -> Event:
        order = self._rng.choice(self._recent_orders)
        payload = order["payload"]
        return self._envelope(
            "return_requested",
            payload["order_id"],
            {
                "return_id": self._uuid(),
                "order_id": payload["order_id"],
                "product_id": payload["product_id"],
                "quantity": 1,
                "reason": self._rng.choice(("size", "damaged", "not_as_described", "changed_mind")),
            },
        )

    def _customer_update(self) -> Event:
        customer = self._customer()
        options = [c for c in CITIES[customer.region] if c != customer.city]
        customer.city = self._rng.choice(options or [customer.city])
        customer.address_version += 1
        return self._envelope(
            "customer_updated",
            customer.customer_id,
            {
                "customer_id": customer.customer_id,
                "region": customer.region,
                "city": customer.city,
                "address_version": customer.address_version,
            },
        )
