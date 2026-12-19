from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any

from pyspark.sql import SparkSession

from commercepulse.streaming.contracts import CONTRACTS, DLQReason
from commercepulse.streaming.transforms import (
    BRONZE_COLUMNS,
    dedup,
    detect_schema_drift,
    parse_envelope,
    split_valid,
    to_dead_letters,
    to_raw,
    to_silver,
)
from tests.streaming.conftest import kafka_frame, simulated


def _good_order(event_id: str = "e1") -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_type": "order_placed",
        "schema_version": 1,
        "event_time": "2026-12-01T00:00:05+00:00",
        "emitted_at": "2026-12-01T00:00:05+00:00",
        "key": "O1",
        "payload": {
            "order_id": "O1",
            "customer_id": "C1",
            "product_id": "P1",
            "category": "home",
            "quantity": 2,
            "unit_price": 100.0,
            "amount": 200.0,
            "currency": "INR",
            "region": "South",
            "city": "Chennai",
        },
    }


def test_bronze_keeps_every_record_untouched(spark: SparkSession) -> None:
    events = simulated(500, malformed_rate=0.05, duplicate_rate=0.05)
    bronze = to_raw(kafka_frame(spark, events))
    assert tuple(bronze.columns) == BRONZE_COLUMNS
    assert bronze.count() == len(events)
    first = bronze.orderBy("kafka_offset").first()
    assert first is not None
    assert json.loads(first["raw_value"]) == events[0]


def test_clean_stream_has_no_dead_letters(spark: SparkSession) -> None:
    events = simulated(2_000)
    valid, invalid = split_valid(parse_envelope(to_raw(kafka_frame(spark, events))))
    assert invalid.count() == 0
    assert valid.count() == 2_000


def test_malformed_generator_records_go_to_dead_letters(spark: SparkSession) -> None:
    events = simulated(5_000, malformed_rate=0.02)
    expected_bad = sum(
        1
        for e in events
        if "event_time" not in e
        or e["event_time"] == "not-a-timestamp"
        or not isinstance(e["payload"], dict)
    )
    valid, invalid = split_valid(parse_envelope(to_raw(kafka_frame(spark, events))))
    assert invalid.count() == expected_bad
    assert valid.count() == len(events) - expected_bad
    reasons = {r["dlq_reason"] for r in invalid.select("dlq_reason").distinct().collect()}
    assert reasons <= {DLQReason.INVALID_EVENT_TIME, DLQReason.PAYLOAD_NOT_OBJECT}


def test_each_dead_letter_reason(spark: SparkSession) -> None:
    base = _good_order()
    cases = {
        DLQReason.UNPARSEABLE_JSON: "{not json",
        DLQReason.MISSING_EVENT_ID: {**base, "event_id": None},
        DLQReason.UNKNOWN_EVENT_TYPE: {**base, "event_type": "refund"},
        DLQReason.UNSUPPORTED_SCHEMA_VERSION: {**base, "schema_version": 9},
        DLQReason.INVALID_EVENT_TIME: {**base, "event_time": "yesterday"},
        DLQReason.PAYLOAD_NOT_OBJECT: {**base, "payload": "<<truncated>>"},
        DLQReason.MISSING_REQUIRED_FIELD: {
            **base,
            "payload": {k: v for k, v in base["payload"].items() if k != "amount"},
        },
    }
    parsed = parse_envelope(to_raw(kafka_frame(spark, list(cases.values()))))
    got = [r["dlq_reason"] for r in parsed.orderBy("kafka_offset").collect()]
    assert got == list(cases.keys())


def test_dead_letter_shape(spark: SparkSession) -> None:
    parsed = parse_envelope(to_raw(kafka_frame(spark, ["{broken"])))
    _, invalid = split_valid(parsed)
    row = to_dead_letters(invalid).first()
    assert row is not None
    assert row["dlq_reason"] == DLQReason.UNPARSEABLE_JSON
    assert row["raw_value"] == "{broken"


def test_silver_orders_are_typed(spark: SparkSession) -> None:
    valid, _ = split_valid(parse_envelope(to_raw(kafka_frame(spark, [_good_order()]))))
    silver = to_silver(valid, CONTRACTS["order_placed"])
    row = silver.first()
    assert row is not None
    assert row["quantity"] == 2 and row["amount"] == 200.0
    # Compare in Spark's UTC session zone; collect() would convert to the host's zone.
    assert silver.selectExpr("cast(event_time as string)").first()[0] == "2026-12-01 00:00:05"
    assert dict(silver.dtypes)["kafka_offset"] == "bigint"


def test_every_event_type_lands_in_its_table(spark: SparkSession) -> None:
    events = simulated(20_000)
    expected = Counter(e["event_type"] for e in events)
    valid, _ = split_valid(parse_envelope(to_raw(kafka_frame(spark, events))))
    valid.cache()
    for event_type, contract in CONTRACTS.items():
        silver = to_silver(valid, contract)
        assert silver.count() == expected[event_type], contract.table
        assert silver.filter(silver[contract.required[0]].isNull()).count() == 0


def test_dedup_removes_duplicate_deliveries(spark: SparkSession) -> None:
    events = simulated(5_000, duplicate_rate=0.05)
    unique = len({e["event_id"] for e in events})
    assert unique < len(events)
    valid, _ = split_valid(parse_envelope(to_raw(kafka_frame(spark, events))))
    assert dedup(valid).count() == unique


def test_dedup_keeps_earliest_offset(spark: SparkSession) -> None:
    order = _good_order("same")
    late_copy = {**order, "emitted_at": "2026-12-01T00:10:00+00:00"}
    valid, _ = split_valid(parse_envelope(to_raw(kafka_frame(spark, [order, late_copy]))))
    rows = dedup(valid).collect()
    assert len(rows) == 1
    assert rows[0]["kafka_offset"] == 0


def test_late_events_keep_their_original_event_time(spark: SparkSession) -> None:
    events = simulated(3_000, late_rate=0.05, late_by_seconds=1_800)
    late_ids = {
        e["event_id"]
        for e in events
        if datetime.fromisoformat(e["emitted_at"]) - datetime.fromisoformat(e["event_time"])
        == timedelta(seconds=1_800)
    }
    valid, invalid = split_valid(parse_envelope(to_raw(kafka_frame(spark, events))))
    assert invalid.count() == 0
    late_rows = valid.filter(valid.event_id.isin(*late_ids)).collect()
    assert len(late_rows) == len(late_ids)
    for row in late_rows:
        gap = row["emitted_at"] - row["event_time"]
        assert gap == timedelta(seconds=1_800)


def test_schema_drift_is_detected_not_dropped(spark: SparkSession) -> None:
    start = datetime(2026, 12, 1, tzinfo=timezone.utc)
    events = simulated(6_000, schema_drift_at=start + timedelta(seconds=30))
    valid, invalid = split_valid(parse_envelope(to_raw(kafka_frame(spark, events))))
    assert invalid.count() == 0
    drift = {(r["event_type"], r["field"]): r for r in detect_schema_drift(valid).collect()}
    assert set(drift) == {("order_placed", "coupon_code")}
    expected = sum(1 for e in events if "coupon_code" in e["payload"])
    assert drift[("order_placed", "coupon_code")]["occurrences"] == expected
    silver = to_silver(valid, CONTRACTS["order_placed"])
    assert "coupon_code" not in silver.columns


def test_no_drift_on_clean_stream(spark: SparkSession) -> None:
    valid, _ = split_valid(parse_envelope(to_raw(kafka_frame(spark, simulated(2_000)))))
    assert detect_schema_drift(valid).count() == 0
