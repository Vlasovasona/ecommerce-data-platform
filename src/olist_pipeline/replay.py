import math
import time
from pathlib import Path
from zipfile import Path as ZipPath
from typing import Protocol

from olist_pipeline.events import build_timeline


class Publisher(Protocol):
    def publish(self, key: str, value: bytes) -> None:
        ...

    def finish(self) -> None:
        """Wait for all pending messages or raise if delivery failed."""
        ...


def replay(
    snapshot: Path | ZipPath, publisher: Publisher, speed: float, max_orders: int = 0,
    *, monotonic=time.monotonic, sleep=time.sleep,
) -> int:
    if not math.isfinite(speed) or speed <= 0 or max_orders < 0:
        raise ValueError("speed must be positive and finite, max_orders must be non-negative")

    events = build_timeline(snapshot, max_orders)
    started_at = monotonic()
    for event in events:
        historical_delay = (event.event_time - events[0].event_time).total_seconds()
        remaining_delay = started_at + historical_delay / speed - monotonic()
        if remaining_delay > 0:
            sleep(remaining_delay)
        publisher.publish(event.order_id, event.to_json())

    publisher.finish()
    return len(events)
