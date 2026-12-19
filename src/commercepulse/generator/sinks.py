"""Where generated events go: stdout, hourly JSONL files, or Kafka topics."""

from __future__ import annotations

import json
import sys
from collections.abc import Iterable
from pathlib import Path
from typing import IO, Any, Protocol

from commercepulse.generator.simulator import Event


class Sink(Protocol):
    def write(self, events: Iterable[Event]) -> int: ...


def _dumps(event: Event) -> str:
    return json.dumps(event, separators=(",", ":"), sort_keys=True, default=str)


class StdoutSink:
    def __init__(self, stream: IO[str] | None = None) -> None:
        self._stream = stream or sys.stdout

    def write(self, events: Iterable[Event]) -> int:
        count = 0
        for event in events:
            self._stream.write(_dumps(event) + "\n")
            count += 1
        return count


class FileSink:
    """Writes JSONL partitioned as <root>/<event_type>/dt=YYYY-MM-DD/hour=HH/part-0.jsonl.

    Records that cannot be routed (no type or no parseable time) land in <root>/_unroutable/.
    """

    def __init__(self, root: Path) -> None:
        self.root = root

    def _path_for(self, event: Event) -> Path:
        event_type = event.get("event_type")
        emitted = str(event.get("emitted_at", ""))
        if not event_type or len(emitted) < 13:
            return self.root / "_unroutable" / "part-0.jsonl"
        day, hour = emitted[:10], emitted[11:13]
        return self.root / str(event_type) / f"dt={day}" / f"hour={hour}" / "part-0.jsonl"

    def write(self, events: Iterable[Event]) -> int:
        handles: dict[Path, IO[str]] = {}
        count = 0
        try:
            for event in events:
                path = self._path_for(event)
                if path not in handles:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    handles[path] = path.open("a", encoding="utf-8")
                handles[path].write(_dumps(event) + "\n")
                count += 1
        finally:
            for handle in handles.values():
                handle.close()
        return count


class KafkaSink:
    """One topic per event type: <prefix>.<event_type>. Keyed by entity id for ordering."""

    def __init__(self, bootstrap_servers: str, topic_prefix: str = "northstar") -> None:
        try:
            from confluent_kafka import Producer
        except ImportError as exc:  # pragma: no cover - depends on optional extra
            raise RuntimeError("Install the kafka extra: pip install '.[kafka]'") from exc
        self._producer: Any = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 20,
            }
        )
        self.topic_prefix = topic_prefix

    def topic_for(self, event: Event) -> str:
        return f"{self.topic_prefix}.{event.get('event_type', 'unknown')}"

    def write(self, events: Iterable[Event]) -> int:  # pragma: no cover - needs a broker
        count = 0
        for event in events:
            key = event.get("key")
            self._producer.produce(
                self.topic_for(event),
                key=str(key).encode() if key else None,
                value=_dumps(event).encode(),
            )
            self._producer.poll(0)
            count += 1
        self._producer.flush()
        return count
