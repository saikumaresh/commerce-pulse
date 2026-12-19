"""Command line entry point: `commercepulse-gen`.

Examples:
    commercepulse-gen --events 1000 --sink stdout
    commercepulse-gen --events 50000 --sink file --out data/landing \\
        --duplicates 0.02 --late 0.01 --malformed 0.005 \\
        --sales-drop South:0.3:2026-12-01T06:00:00+00:00 \\
        --stock-out P00007:2026-12-01T03:00:00+00:00 \\
        --schema-drift-at 2026-12-01T08:00:00+00:00
    commercepulse-gen --events 0 --sink kafka   # 0 means run forever
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from commercepulse.generator.catalog import REGIONS
from commercepulse.generator.faults import FaultConfig, SalesDrop, StockOut
from commercepulse.generator.simulator import Simulator, SimulatorConfig
from commercepulse.generator.sinks import FileSink, KafkaSink, Sink, StdoutSink


def _parse_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError(f"timestamp needs a timezone offset: {value}")
    return parsed


def _parse_sales_drop(value: str) -> SalesDrop:
    try:
        region, pct, start = value.split(":", 2)
        if region not in REGIONS:
            raise ValueError(f"unknown region {region}; choose from {', '.join(REGIONS)}")
        return SalesDrop(region=region, drop_pct=float(pct), start=_parse_time(start))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"bad --sales-drop '{value}': {exc}") from exc


def _parse_stock_out(value: str) -> StockOut:
    try:
        product_id, start = value.split(":", 1)
        return StockOut(product_id=product_id, start=_parse_time(start))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"bad --stock-out '{value}': {exc}") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="commercepulse-gen",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--events", type=int, default=1_000, help="records to emit; 0 = forever")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--rate", type=float, default=50.0, help="simulated events per second")
    parser.add_argument(
        "--start",
        type=_parse_time,
        default=None,
        help="simulated start time (ISO 8601 with offset)",
    )
    parser.add_argument("--sink", choices=("stdout", "file", "kafka"), default="stdout")
    parser.add_argument("--out", type=Path, default=Path("data/landing"))
    parser.add_argument(
        "--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    parser.add_argument("--topic-prefix", default=os.getenv("KAFKA_TOPIC_PREFIX", "northstar"))
    parser.add_argument("--duplicates", type=float, default=0.0)
    parser.add_argument("--late", type=float, default=0.0)
    parser.add_argument("--late-by", type=int, default=900, help="seconds")
    parser.add_argument("--malformed", type=float, default=0.0)
    parser.add_argument("--schema-drift-at", type=_parse_time, default=None)
    parser.add_argument(
        "--sales-drop",
        type=_parse_sales_drop,
        action="append",
        default=[],
        metavar="REGION:PCT:START",
    )
    parser.add_argument(
        "--stock-out",
        type=_parse_stock_out,
        action="append",
        default=[],
        metavar="PRODUCT_ID:START",
    )
    return parser


def config_from_args(args: argparse.Namespace) -> SimulatorConfig:
    faults = FaultConfig(
        duplicate_rate=args.duplicates,
        late_rate=args.late,
        late_by_seconds=args.late_by,
        malformed_rate=args.malformed,
        schema_drift_at=args.schema_drift_at,
        sales_drops=tuple(args.sales_drop),
        stock_outs=tuple(args.stock_out),
    )
    base = SimulatorConfig(seed=args.seed, events_per_second=args.rate, faults=faults)
    if args.start is None:
        return base
    return SimulatorConfig(
        seed=args.seed, events_per_second=args.rate, faults=faults, start=args.start
    )


def make_sink(args: argparse.Namespace) -> Sink:
    if args.sink == "file":
        return FileSink(args.out)
    if args.sink == "kafka":  # pragma: no cover - needs a broker
        return KafkaSink(args.bootstrap, args.topic_prefix)
    return StdoutSink()


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config = config_from_args(args)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    simulator = Simulator(config)
    sink = make_sink(args)
    batch = 10_000
    total = 0
    if args.events > 0:
        total = sink.write(simulator.events(args.events))
    else:  # pragma: no cover - runs until interrupted
        try:
            while True:
                total += sink.write(simulator.events(batch))
        except KeyboardInterrupt:
            pass
    print(
        f"wrote {total} records; simulated clock at {simulator.clock.isoformat()}", file=sys.stderr
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
