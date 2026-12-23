"""Broker- and DB-decoupled batch stream processor linking validation, windowing, and sink."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from pipeline.models import (
    DeadLetterRecord,
    LateEventRecord,
    SensorEvent,
    WindowAggregate,
)
from pipeline.validation import validate_raw_message
from pipeline.windowing import TumblingWindowEngine

logger = logging.getLogger("pipeline.processor")


@dataclass
class SinkBatch:
    """Changes accumulated across a consumer micro-batch to commit in one DB transaction."""

    window_upserts: dict[tuple[datetime, str], WindowAggregate] = field(default_factory=dict)
    late_events: list[LateEventRecord] = field(default_factory=list)
    dead_letters: list[DeadLetterRecord] = field(default_factory=list)
    processed_events: list[tuple[SensorEvent, str]] = field(default_factory=list)
    watermarks: dict[str, datetime] = field(default_factory=dict)

    @property
    def is_empty(self) -> bool:
        return not (
            self.window_upserts
            or self.late_events
            or self.dead_letters
            or self.processed_events
            or self.watermarks
        )


@dataclass(frozen=True)
class RecoveryState:
    aggregates: list[WindowAggregate]
    watermarks: dict[str, datetime]
    seen_event_ids: set[str]


class SinkStoreProtocol(Protocol):
    def load_recovery_state(self) -> RecoveryState: ...
    def commit_batch(self, batch: SinkBatch) -> None: ...


@dataclass(frozen=True)
class IncomingKafkaMessage:
    raw_value: bytes | str | None
    topic: str
    partition: int
    offset: int
    stream_seq: str | int | None = None


class StreamProcessor:
    """Pure-Python batch coordinator linking validation, windowing, and transactional sink.

    Safe-sink commit protocol:
      1. Validate and process incoming messages in `TumblingWindowEngine`.
      2. Commit the batch atomically to PostgreSQL (`sink.commit_batch(batch)`).
      3. Only AFTER `sink.commit_batch` succeeds may the Kafka consumer commit offsets.
      4. If `sink.commit_batch` fails, `rehydrate_from_sink()` restores in-memory
         accumulators to exact committed DB state and no offset is committed.
    """

    def __init__(
        self,
        *,
        window_size_seconds: int,
        allowed_lateness_seconds: int,
        sink: SinkStoreProtocol,
    ) -> None:
        self.window_size_seconds = window_size_seconds
        self.allowed_lateness_seconds = allowed_lateness_seconds
        self.sink = sink
        self.engine = TumblingWindowEngine(
            window_size_seconds=window_size_seconds,
            allowed_lateness_seconds=allowed_lateness_seconds,
        )
        self.total_aggregated = 0
        self.total_late = 0
        self.total_dead_letters = 0
        self.total_duplicates = 0
        self.rehydrate_from_sink()

    def rehydrate_from_sink(self) -> None:
        """Reset and hydrate pure-Python window accumulators from committed DB state."""
        state = self.sink.load_recovery_state()
        self.engine = TumblingWindowEngine(
            window_size_seconds=self.window_size_seconds,
            allowed_lateness_seconds=self.allowed_lateness_seconds,
        )
        self.engine.hydrate_state(
            aggregates=state.aggregates,
            watermarks=state.watermarks,
            seen_event_ids=state.seen_event_ids,
        )

    def process_and_persist_messages(self, messages: list[IncomingKafkaMessage]) -> SinkBatch:
        """Validate, aggregate, and transactionally persist a batch of messages to DB."""
        batch = SinkBatch()

        for msg in messages:
            seq_id = (
                msg.stream_seq
                if msg.stream_seq is not None
                else f"{msg.topic}:{msg.partition}:{msg.offset}"
            )
            validation = validate_raw_message(
                msg.raw_value,
                stream_seq=seq_id,
                kafka_topic=msg.topic,
                kafka_partition=msg.partition,
                kafka_offset=msg.offset,
            )

            if not validation.is_valid:
                assert validation.dead_letter is not None
                batch.dead_letters.append(validation.dead_letter)
                self.total_dead_letters += 1
                continue

            assert validation.event is not None
            decision = self.engine.process_event(validation.event)

            if decision.status == "DUPLICATE":
                self.total_duplicates += 1
                continue

            if decision.max_event_time is not None:
                prev_wm = batch.watermarks.get(validation.event.entity_id)
                if prev_wm is None or decision.max_event_time > prev_wm:
                    batch.watermarks[validation.event.entity_id] = decision.max_event_time

            if decision.status == "AGGREGATED":
                assert decision.aggregate is not None
                win_key = (decision.aggregate.window_start, decision.aggregate.entity_id)
                batch.window_upserts[win_key] = decision.aggregate
                batch.processed_events.append((validation.event, "AGGREGATED"))
                self.total_aggregated += 1
            elif decision.status == "LATE":
                assert decision.late_record is not None
                batch.late_events.append(decision.late_record)
                batch.processed_events.append((validation.event, "LATE"))
                self.total_late += 1

        try:
            self.sink.commit_batch(batch)
        except Exception:
            logger.exception("Database batch commit failed; rolling back in-memory state.")
            self.rehydrate_from_sink()
            raise

        return batch
