from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Any

import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from commercepulse.generator import FaultConfig, Simulator, SimulatorConfig  # noqa: E402


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[2]")
        .appName("commercepulse-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def kafka_frame(spark: SparkSession, events: list[Any], topic: str = "northstar.test") -> DataFrame:
    """Shape records like the Spark Kafka source does: binary key/value plus coordinates."""
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    rows = []
    for offset, event in enumerate(events):
        value = event if isinstance(event, str) else json.dumps(event)
        key = event.get("key") if isinstance(event, dict) else None
        rows.append(
            (
                key.encode() if key else None,
                value.encode(),
                topic,
                offset % 3,
                offset,
                now,
            )
        )
    return spark.createDataFrame(
        rows,
        "key BINARY, value BINARY, topic STRING, partition INT, offset LONG, timestamp TIMESTAMP",
    )


def simulated(n: int, **faults: Any) -> list[dict[str, Any]]:
    config = SimulatorConfig(
        seed=11, start=datetime(2026, 12, 1, tzinfo=timezone.utc), faults=FaultConfig(**faults)
    )
    return list(Simulator(config).events(n))
