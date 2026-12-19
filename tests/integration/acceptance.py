"""Phase 2 acceptance checks, run with spark-submit against the live Iceberg catalog.

The expected numbers are recomputed by replaying the generator with the same seed and
flags that produced the Kafka data, so the checks need no shared state with the producer.

T-1 Exactly once : Bronze holds every record once; each Silver table holds each event once.
T-2 Dead letters : every malformed record is in the dead-letter table with a reason.
T-3 Schema drift : the new field is logged, Silver columns are unchanged, nothing is lost.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from datetime import datetime
from typing import Any

from commercepulse.generator import FaultConfig, Simulator, SimulatorConfig
from commercepulse.streaming.contracts import CONTRACTS
from commercepulse.streaming.job import build_session
from commercepulse.streaming.lakehouse import (
    BRONZE_EVENTS,
    DEAD_LETTERS,
    SCHEMA_DRIFT,
    silver_table,
)


def _is_malformed(e: dict[str, Any]) -> bool:
    return (
        "event_time" not in e
        or e["event_time"] == "not-a-timestamp"
        or not isinstance(e.get("payload"), dict)
    )


def expected(args: argparse.Namespace) -> dict[str, Any]:
    faults = FaultConfig(
        duplicate_rate=args.duplicates,
        late_rate=args.late,
        late_by_seconds=args.late_by,
        malformed_rate=args.malformed,
        schema_drift_at=datetime.fromisoformat(args.schema_drift_at),
    )
    events = list(Simulator(SimulatorConfig(seed=args.seed, faults=faults)).events(args.events))
    valid = [e for e in events if not _is_malformed(e)]
    per_type = Counter()
    seen: set[str] = set()
    for e in valid:
        if e["event_id"] not in seen:
            seen.add(e["event_id"])
            per_type[e["event_type"]] += 1
    return {
        "records": len(events),
        "malformed": len(events) - len(valid),
        "duplicate_deliveries": len(valid) - len(seen),
        "silver_per_type": dict(per_type),
        "drift_occurrences": sum(1 for e in valid if "coupon_code" in e["payload"]),
        "late_unique": len(
            {
                e["event_id"]
                for e in valid
                if datetime.fromisoformat(e["emitted_at"]) > datetime.fromisoformat(e["event_time"])
            }
        ),
    }


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--duplicates", type=float, default=0.0)
    parser.add_argument("--late", type=float, default=0.0)
    parser.add_argument("--late-by", type=int, default=900)
    parser.add_argument("--malformed", type=float, default=0.0)
    parser.add_argument("--schema-drift-at", required=True)
    args = parser.parse_args(argv)

    want = expected(args)
    spark = build_session("commercepulse-acceptance")
    results: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str) -> None:
        results.append((name, ok, detail))

    # T-1 Bronze: every Kafka record exactly once.
    bronze = spark.table(BRONZE_EVENTS)
    bronze_rows = bronze.count()
    bronze_keys = bronze.select("kafka_topic", "kafka_partition", "kafka_offset").distinct().count()
    check(
        "T-1 bronze holds every record",
        bronze_rows == want["records"],
        f"{bronze_rows} rows, expected {want['records']}",
    )
    check(
        "T-1 bronze has no repeated offsets",
        bronze_rows == bronze_keys,
        f"{bronze_rows} rows, {bronze_keys} distinct offsets",
    )

    # T-1 Silver: each event exactly once, duplicates removed.
    silver_total = 0
    for event_type, contract in CONTRACTS.items():
        table = spark.table(silver_table(contract))
        rows = table.count()
        distinct = table.select("event_id").distinct().count()
        silver_total += rows
        exp = want["silver_per_type"].get(event_type, 0)
        check(
            f"T-1 silver.{contract.table} exactly once",
            rows == exp and rows == distinct,
            f"{rows} rows, {distinct} distinct, expected {exp}",
        )
    check(
        "T-1 duplicate deliveries removed",
        silver_total == sum(want["silver_per_type"].values()),
        f"{want['duplicate_deliveries']} duplicate deliveries dropped",
    )

    # T-2 Dead letters.
    dead = spark.table(DEAD_LETTERS)
    dead_rows = dead.count()
    no_reason = dead.filter("dlq_reason IS NULL").count()
    reasons = {r[0]: r[1] for r in dead.groupBy("dlq_reason").count().collect()}
    check(
        "T-2 every malformed record dead-lettered",
        dead_rows == want["malformed"] and no_reason == 0,
        f"{dead_rows} dead letters, expected {want['malformed']}, reasons {reasons}",
    )

    # T-3 Schema drift.
    drift = {
        (r["event_type"], r["field"]): r["occurrences"] for r in spark.table(SCHEMA_DRIFT).collect()
    }
    got = drift.get(("order_placed", "coupon_code"))
    check(
        "T-3 drift logged with exact count",
        set(drift) == {("order_placed", "coupon_code")} and got == want["drift_occurrences"],
        f"logged {drift}, expected {want['drift_occurrences']}",
    )
    orders_cols = set(spark.table(silver_table(CONTRACTS["order_placed"])).columns)
    check(
        "T-3 silver schema unchanged",
        "coupon_code" not in orders_cols,
        f"{len(orders_cols)} columns",
    )

    width = max(len(n) for n, _, _ in results)
    for name, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name:<{width}}  {detail}")
    summary = {"expected": want, "passed": sum(ok for _, ok, _ in results), "total": len(results)}
    print("SUMMARY " + json.dumps(summary, sort_keys=True))
    spark.stop()
    return 0 if all(ok for _, ok, _ in results) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
