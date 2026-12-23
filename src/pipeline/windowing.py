"""Custom pure-Python event-time tumbling window and watermark engine.

Implemented from scratch without Flink, Spark, or external stream-processing libraries,
and fully decoupled from Kafka and PostgreSQL for deterministic unit testing.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Iterable

from pipeline.models import (
    LateEventRecord,
    ProcessingDecision,
    SensorEvent,
    WindowAggregate,
)


@dataclass
class _WindowAccumulator:
    """Mutable internal accumulator for one (window_start, entity_id) tumbling window."""

    window_start: datetime
    window_end: datetime
    entity_id: str
    event_count: int = 0
    sum_value: float = 0.0

    def add(self, value: float) -> None:
        self.event_count += 1
        self.sum_value += value

    def to_snapshot(self) -> WindowAggregate:
        avg = self.sum_value / self.event_count if self.event_count > 0 else 0.0
        return WindowAggregate(
            window_start=self.window_start,
            window_end=self.window_end,
            entity_id=self.entity_id,
            event_count=self.event_count,
            sum_value=self.sum_value,
            avg_value=avg,
        )


class TumblingWindowEngine:
    """Event-time tumbling window aggregator with bounded-out-of-orderness watermarks.

    Watermark & window closure rule:
      - Each event with timestamp `t` belongs to the fixed non-overlapping tumbling window
        `[W_start, W_end)` where `W_start = floor(t / W) * W` and `W_end = W_start + W`.
      - Because Kafka messages are keyed by `entity_id`, all events for an entity arrive
        on a single partition. The engine tracks `T_max(entity_id)`, the maximum valid
        event timestamp observed for that entity, and defines the entity watermark:
            watermark(entity_id) = T_max(entity_id) - allowed_lateness
      - A window `[W_start, W_end)` is CLOSED once `W_end <= watermark(entity_id)`
        (equivalently, `T_max(entity_id) >= W_end + allowed_lateness`).
      - Events whose target window is still open (`W_end > watermark`) update the window's
        running count, sum, and average — even if they arrive out-of-order within the
        allowed lateness budget.
      - Events whose target window is already closed (`W_end <= watermark`) are emitted
        as `LateEventRecord`s and never alter closed window aggregates.
    """

    def __init__(
        self,
        window_size_seconds: int = 60,
        allowed_lateness_seconds: int = 30,
    ) -> None:
        if window_size_seconds <= 0:
            raise ValueError("window_size_seconds must be positive")
        if allowed_lateness_seconds < 0:
            raise ValueError("allowed_lateness_seconds cannot be negative")

        self.window_size_seconds = window_size_seconds
        self.allowed_lateness_seconds = allowed_lateness_seconds
        self._allowed_lateness_delta = timedelta(seconds=allowed_lateness_seconds)

        self._windows: dict[tuple[datetime, str], _WindowAccumulator] = {}
        self._max_event_time_by_entity: dict[str, datetime] = {}
        self._seen_event_ids: set[str] = set()

    def assign_window(self, event_time: datetime) -> tuple[datetime, datetime]:
        """Map an event timestamp to its UTC tumbling window `[window_start, window_end)`."""
        utc_time = event_time.astimezone(timezone.utc)
        epoch_seconds = math.floor(utc_time.timestamp())
        start_epoch = (epoch_seconds // self.window_size_seconds) * self.window_size_seconds
        window_start = datetime.fromtimestamp(start_epoch, tz=timezone.utc)
        window_end = window_start + timedelta(seconds=self.window_size_seconds)
        return window_start, window_end

    def hydrate_state(
        self,
        aggregates: Iterable[WindowAggregate],
        watermarks: dict[str, datetime],
        seen_event_ids: Iterable[str],
    ) -> None:
        """Restore persisted window accumulators, watermarks, and processed IDs on restart."""
        for agg in aggregates:
            w_start = agg.window_start.astimezone(timezone.utc)
            w_end = agg.window_end.astimezone(timezone.utc)
            self._windows[(w_start, agg.entity_id)] = _WindowAccumulator(
                window_start=w_start,
                window_end=w_end,
                entity_id=agg.entity_id,
                event_count=agg.event_count,
                sum_value=agg.sum_value,
            )

        for entity_id, max_ts in watermarks.items():
            self._max_event_time_by_entity[entity_id] = max_ts.astimezone(timezone.utc)

        self._seen_event_ids.update(seen_event_ids)

    def get_watermark(self, entity_id: str) -> datetime | None:
        """Return current watermark `T_max - allowed_lateness` for `entity_id`, or None."""
        max_ts = self._max_event_time_by_entity.get(entity_id)
        if max_ts is None:
            return None
        return max_ts - self._allowed_lateness_delta

    def is_window_closed(self, entity_id: str, window_end: datetime) -> bool:
        """Return True iff `window_end <= watermark(entity_id)`."""
        watermark = self.get_watermark(entity_id)
        if watermark is None:
            return False
        return window_end <= watermark

    def process_event(self, event: SensorEvent) -> ProcessingDecision:
        """Process one validated event and update either its window aggregate or late-events."""
        utc_event_time = event.event_time.astimezone(timezone.utc)
        window_start, window_end = self.assign_window(utc_event_time)

        if event.event_id in self._seen_event_ids:
            max_ts = self._max_event_time_by_entity.get(event.entity_id)
            watermark = self.get_watermark(event.entity_id)
            existing_acc = self._windows.get((window_start, event.entity_id))
            return ProcessingDecision(
                status="DUPLICATE",
                event=event,
                window_start=window_start,
                window_end=window_end,
                max_event_time=max_ts,
                watermark=watermark,
                aggregate=existing_acc.to_snapshot() if existing_acc else None,
            )

        prev_max_ts = self._max_event_time_by_entity.get(event.entity_id)
        is_out_of_order = prev_max_ts is not None and utc_event_time < prev_max_ts

        if prev_max_ts is None or utc_event_time > prev_max_ts:
            max_ts = utc_event_time
            self._max_event_time_by_entity[event.entity_id] = max_ts
        else:
            max_ts = prev_max_ts

        watermark = max_ts - self._allowed_lateness_delta
        self._seen_event_ids.add(event.event_id)

        # Check window closure against updated watermark
        if window_end <= watermark:
            # Event arrived after allowed lateness expired -> route to late_events
            lateness_seconds = (max_ts - window_end).total_seconds()
            late_record = LateEventRecord(
                event_id=event.event_id,
                entity_id=event.entity_id,
                event_time=utc_event_time,
                temperature_c=event.temperature_c,
                window_start=window_start,
                window_end=window_end,
                watermark_at_arrival=watermark,
                lateness_seconds=lateness_seconds,
            )
            return ProcessingDecision(
                status="LATE",
                event=event,
                window_start=window_start,
                window_end=window_end,
                max_event_time=max_ts,
                watermark=watermark,
                is_out_of_order=True,
                late_record=late_record,
            )

        # Window is open -> accumulate into (window_start, entity_id)
        key = (window_start, event.entity_id)
        accumulator = self._windows.get(key)
        if accumulator is None:
            accumulator = _WindowAccumulator(
                window_start=window_start,
                window_end=window_end,
                entity_id=event.entity_id,
            )
            self._windows[key] = accumulator

        accumulator.add(event.temperature_c)
        return ProcessingDecision(
            status="AGGREGATED",
            event=event,
            window_start=window_start,
            window_end=window_end,
            max_event_time=max_ts,
            watermark=watermark,
            is_out_of_order=is_out_of_order,
            aggregate=accumulator.to_snapshot(),
        )

    def all_aggregates(self) -> list[WindowAggregate]:
        """Return snapshots of all accumulated windows sorted by (window_start, entity_id)."""
        return [
            self._windows[key].to_snapshot()
            for key in sorted(self._windows.keys(), key=lambda k: (k[0], k[1]))
        ]
