"""Fault switches used to test the pipeline's guarantees and the AI incident assistant.

Each fault maps to an acceptance test in the requirements:
- duplicates and late events: exactly-once and watermark dedup (T-1)
- malformed records: dead-letter topic (T-2)
- schema drift: Iceberg schema evolution and drift checks (T-3)
- stock-out and sales drop: quality checks, anomaly model and incident triage (T-7, T-14)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True)
class SalesDrop:
    region: str
    start: datetime
    drop_pct: float  # 0.3 means 30% fewer orders in that region

    def __post_init__(self) -> None:
        if not 0.0 < self.drop_pct <= 1.0:
            raise ValueError("drop_pct must be in (0, 1]")


@dataclass(frozen=True)
class StockOut:
    product_id: str
    start: datetime


@dataclass(frozen=True)
class FaultConfig:
    duplicate_rate: float = 0.0
    late_rate: float = 0.0
    late_by_seconds: int = 900
    malformed_rate: float = 0.0
    schema_drift_at: datetime | None = None
    sales_drops: tuple[SalesDrop, ...] = field(default_factory=tuple)
    stock_outs: tuple[StockOut, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        for name in ("duplicate_rate", "late_rate", "malformed_rate"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be between 0 and 1")
        if self.late_by_seconds < 0:
            raise ValueError("late_by_seconds must be non-negative")

    def drop_factor(self, region: str, at: datetime) -> float:
        """Multiplier on order probability for a region at a given time."""
        factor = 1.0
        for drop in self.sales_drops:
            if drop.region == region and at >= drop.start:
                factor *= 1.0 - drop.drop_pct
        return factor

    def is_stocked_out(self, product_id: str, at: datetime) -> bool:
        return any(s.product_id == product_id and at >= s.start for s in self.stock_outs)

    def drift_active(self, at: datetime) -> bool:
        return self.schema_drift_at is not None and at >= self.schema_drift_at
