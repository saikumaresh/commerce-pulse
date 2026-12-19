from __future__ import annotations

import io
import json
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from commercepulse.generator import FaultConfig, Simulator, SimulatorConfig
from commercepulse.generator.cli import main
from commercepulse.generator.faults import SalesDrop, StockOut
from commercepulse.generator.sinks import FileSink, KafkaSink, StdoutSink

START = datetime(2026, 12, 1, tzinfo=timezone.utc)


def run(n: int = 5_000, **faults: object) -> list[dict[str, object]]:
    config = SimulatorConfig(seed=7, start=START, faults=FaultConfig(**faults))  # type: ignore[arg-type]
    return list(Simulator(config).events(n))


def test_same_seed_gives_identical_stream() -> None:
    assert run(2_000) == run(2_000)


def test_different_seed_changes_stream() -> None:
    a = list(Simulator(SimulatorConfig(seed=1, start=START)).events(500))
    b = list(Simulator(SimulatorConfig(seed=2, start=START)).events(500))
    assert a != b


def test_clean_stream_has_unique_ids_and_valid_envelopes() -> None:
    events = run()
    ids = [e["event_id"] for e in events]
    assert len(ids) == len(set(ids))
    for event in events:
        assert set(event) == {
            "event_id",
            "event_type",
            "schema_version",
            "event_time",
            "emitted_at",
            "key",
            "payload",
        }
        assert event["event_time"] == event["emitted_at"]
        assert isinstance(event["payload"], dict)


def test_every_order_is_followed_by_its_payment() -> None:
    events = run()
    for i, event in enumerate(events[:-1]):
        if event["event_type"] == "order_placed":
            nxt = events[i + 1]
            assert nxt["event_type"] == "payment"
            assert nxt["payload"]["order_id"] == event["payload"]["order_id"]  # type: ignore[index]


def test_event_mix_covers_all_types() -> None:
    counts = Counter(e["event_type"] for e in run(20_000))
    for event_type in (
        "click",
        "order_placed",
        "payment",
        "inventory_adjusted",
        "return_requested",
        "customer_updated",
    ):
        assert counts[event_type] > 0
    # The stream can stop between an order and its payment, so allow one in flight.
    assert counts["order_placed"] - counts["payment"] in (0, 1)


def test_clock_moves_forward() -> None:
    events = run(1_000)
    times = [datetime.fromisoformat(str(e["emitted_at"])) for e in events]
    assert times == sorted(times)
    assert times[-1] > START


def test_duplicates_repeat_event_ids() -> None:
    events = run(10_000, duplicate_rate=0.05)
    counts = Counter(e["event_id"] for e in events)
    dupes = sum(1 for c in counts.values() if c > 1)
    assert 300 < dupes < 700


def test_late_events_are_older_than_emission() -> None:
    events = run(10_000, late_rate=0.02, late_by_seconds=600)
    late = [
        e
        for e in events
        if datetime.fromisoformat(str(e["emitted_at"]))
        - datetime.fromisoformat(str(e["event_time"]))
        == timedelta(seconds=600)
    ]
    assert 100 < len(late) < 300


def test_malformed_records_break_the_contract() -> None:
    events = run(10_000, malformed_rate=0.01)
    broken = [
        e
        for e in events
        if "event_time" not in e
        or e["event_time"] == "not-a-timestamp"
        or not isinstance(e["payload"], dict)
    ]
    assert 50 < len(broken) < 160


def test_schema_drift_adds_coupon_field_after_cutover() -> None:
    cutover = START + timedelta(seconds=60)
    events = run(10_000, schema_drift_at=cutover)
    orders = [e for e in events if e["event_type"] == "order_placed"]
    before = [o for o in orders if datetime.fromisoformat(str(o["event_time"])) < cutover]
    after = [o for o in orders if datetime.fromisoformat(str(o["event_time"])) >= cutover]
    assert before and after
    assert all(o["schema_version"] == 1 and "coupon_code" not in o["payload"] for o in before)  # type: ignore[operator]
    assert all(o["schema_version"] == 2 and "coupon_code" in o["payload"] for o in after)  # type: ignore[operator]


def _orders_by_region(events: list[dict[str, object]]) -> Counter[str]:
    return Counter(
        e["payload"]["region"]  # type: ignore[index]
        for e in events
        if e["event_type"] == "order_placed"
    )


def test_sales_drop_reduces_orders_in_region() -> None:
    baseline = _orders_by_region(run(40_000))
    dropped = _orders_by_region(
        run(40_000, sales_drops=(SalesDrop(region="South", start=START, drop_pct=0.5),))
    )
    assert dropped["South"] < baseline["South"] * 0.7
    assert dropped["North"] > baseline["North"] * 0.8


def test_stock_out_stops_orders_for_product() -> None:
    sim = Simulator(
        SimulatorConfig(
            seed=3,
            start=START,
            faults=FaultConfig(stock_outs=(StockOut(product_id="P00000", start=START),)),
        )
    )
    events = list(sim.events(30_000))
    orders = [
        e
        for e in events
        if e["event_type"] == "order_placed" and e["payload"]["product_id"] == "P00000"
    ]
    signals = [
        e
        for e in events
        if e["event_type"] == "click"
        and e["payload"]["product_id"] == "P00000"
        and e["payload"]["action"] == "out_of_stock"
    ]
    assert orders == []
    assert signals
    assert sim.catalog.stock["P00000"] == 0


def test_customer_updates_bump_address_version() -> None:
    events = [e for e in run(20_000) if e["event_type"] == "customer_updated"]
    assert events
    assert all(e["payload"]["address_version"] >= 2 for e in events)  # type: ignore[index]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"duplicate_rate": 1.5},
        {"late_rate": -0.1},
        {"malformed_rate": 2.0},
        {"late_by_seconds": -1},
    ],
)
def test_fault_config_rejects_bad_values(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        FaultConfig(**kwargs)  # type: ignore[arg-type]


def test_sales_drop_rejects_bad_pct() -> None:
    with pytest.raises(ValueError):
        SalesDrop(region="South", start=START, drop_pct=0.0)


def test_simulator_config_validation() -> None:
    with pytest.raises(ValueError):
        SimulatorConfig(events_per_second=0)
    with pytest.raises(ValueError):
        SimulatorConfig(start=datetime(2026, 12, 1))


def test_stdout_sink_writes_jsonl() -> None:
    buf = io.StringIO()
    count = StdoutSink(buf).write(run(10))
    lines = buf.getvalue().splitlines()
    assert count == len(lines) == 10
    assert json.loads(lines[0])["event_id"]


def test_file_sink_partitions_by_type_and_hour(tmp_path: Path) -> None:
    events = run(2_000, malformed_rate=0.02)
    written = FileSink(tmp_path).write(events)
    assert written == len(events)
    files = list(tmp_path.rglob("*.jsonl"))
    assert any("order_placed/dt=2026-12-01/hour=00" in str(f) for f in files)
    total_lines = sum(len(f.read_text().splitlines()) for f in files)
    assert total_lines == len(events)


def test_file_sink_routes_untyped_records(tmp_path: Path) -> None:
    FileSink(tmp_path).write([{"payload": "x"}])
    assert (tmp_path / "_unroutable" / "part-0.jsonl").exists()


def test_kafka_topic_naming() -> None:
    sink = KafkaSink.__new__(KafkaSink)
    sink.topic_prefix = "northstar"
    assert sink.topic_for({"event_type": "order_placed"}) == "northstar.order_placed"
    assert sink.topic_for({}) == "northstar.unknown"


def test_cli_file_sink_with_faults(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code = main(
        [
            "--events",
            "3000",
            "--sink",
            "file",
            "--out",
            str(tmp_path),
            "--duplicates",
            "0.01",
            "--late",
            "0.01",
            "--malformed",
            "0.01",
            "--start",
            "2026-12-01T00:00:00+00:00",
            "--sales-drop",
            "South:0.3:2026-12-01T00:00:10+00:00",
            "--stock-out",
            "P00007:2026-12-01T00:00:00+00:00",
            "--schema-drift-at",
            "2026-12-01T00:00:30+00:00",
        ]
    )
    assert code == 0
    assert "wrote 3000 records" in capsys.readouterr().err
    assert list(tmp_path.rglob("*.jsonl"))


def test_cli_stdout(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--events", "5"]) == 0
    assert len(capsys.readouterr().out.splitlines()) == 5


@pytest.mark.parametrize(
    "bad",
    [
        ["--sales-drop", "Mars:0.3:2026-12-01T00:00:00+00:00"],
        ["--sales-drop", "South:0.3:2026-12-01T00:00:00"],
        ["--stock-out", "P1"],
    ],
)
def test_cli_rejects_bad_fault_args(bad: list[str]) -> None:
    with pytest.raises(SystemExit):
        main(["--events", "1", *bad])


def test_cli_reports_invalid_rates(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--events", "1", "--duplicates", "3"]) == 2
    assert "error" in capsys.readouterr().err
