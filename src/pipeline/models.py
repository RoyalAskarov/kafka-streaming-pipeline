"""Pure domain models for telemetry events, window aggregates, late events, and dead letters."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

ProcessingStatus = Literal["AGGREGATED", "LATE", "DUPLICATE"]


@dataclass(frozen=True)
class SensorEvent:
    """Validated IoT weather/telemetry sensor event."""

    event_id: str
    event_time: datetime
    entity_id: str
    temperature_c: float


@dataclass(frozen=True)
class DeadLetterRecord:
    """Invalid or malformed message captured for dead-letter persistence."""

    message_fingerprint: str
    raw_payload: str
    error_reason: str
    kafka_topic: str | None = None
    kafka_partition: int | None = None
    kafka_offset: int | None = None


@dataclass(frozen=True)
class ValidationResult:
    """Outcome of validating an incoming raw payload."""

    is_valid: bool
    event: SensorEvent | None = None
    dead_letter: DeadLetterRecord | None = None


@dataclass(frozen=True)
class WindowAggregate:
    """Immutable snapshot of a tumbling window aggregate for one entity."""

    window_start: datetime
    window_end: datetime
    entity_id: str
    event_count: int
    sum_value: float
    avg_value: float


@dataclass(frozen=True)
class LateEventRecord:
    """Valid event that arrived after its target tumbling window had already closed."""

    event_id: str
    entity_id: str
    event_time: datetime
    temperature_c: float
    window_start: datetime
    window_end: datetime
    watermark_at_arrival: datetime
    lateness_seconds: float


@dataclass(frozen=True)
class ProcessingDecision:
    """Decision returned by the pure-Python windowing engine for one validated event."""

    status: ProcessingStatus
    event: SensorEvent
    window_start: datetime
    window_end: datetime
    max_event_time: datetime | None = None
    watermark: datetime | None = None
    is_out_of_order: bool = False
    aggregate: WindowAggregate | None = None
    late_record: LateEventRecord | None = None
