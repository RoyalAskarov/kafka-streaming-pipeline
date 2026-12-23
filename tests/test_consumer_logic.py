"""Unit tests for StreamProcessor crash-recovery, redelivery idempotency, and rollback safety."""

from __future__ import annotations

import json
from datetime import datetime

import pytest

from pipeline.models import DeadLetterRecord, LateEventRecord, WindowAggregate
from pipeline.processor import (
    IncomingKafkaMessage,
    RecoveryState,
    SinkBatch,
    StreamProcessor,
)


class FakeTransactionalSink:
    """In-memory fake implementing PostgreSQL upsert & unique-key semantics for unit tests."""

    def __init__(self) -> None:
        self.windows: dict[tuple[datetime, str], WindowAggregate] = {}
        self.late_events: dict[str, LateEventRecord] = {}
        self.dead_letters: dict[str, DeadLetterRecord] = {}
        self.seen_event_ids: set[str] = set()
        self.watermarks: dict[str, datetime] = {}
        self.fail_next_commit = False

    def load_recovery_state(self) -> RecoveryState:
        return RecoveryState(
            aggregates=list(self.windows.values()),
            watermarks=dict(self.watermarks),
            seen_event_ids=set(self.seen_event_ids),
        )

    def commit_batch(self, batch: SinkBatch) -> None:
        if self.fail_next_commit:
            self.fail_next_commit = False
            raise RuntimeError("Simulated database outage during commit")

        for key, agg in batch.window_upserts.items():
            # Mirrors ON CONFLICT (window_start, entity_id) DO UPDATE SET ...
            self.windows[key] = agg

        for late in batch.late_events:
            self.late_events.setdefault(late.event_id, late)

        for dl in batch.dead_letters:
            self.dead_letters.setdefault(dl.message_fingerprint, dl)

        for ev, _outcome in batch.processed_events:
            self.seen_event_ids.add(ev.event_id)

        for ent, max_ts in batch.watermarks.items():
            prev = self.watermarks.get(ent)
            if prev is None or max_ts > prev:
                self.watermarks[ent] = max_ts


def _msg(payload: str, seq: int) -> IncomingKafkaMessage:
    return IncomingKafkaMessage(
        raw_value=payload.encode("utf-8"),
        topic="iot-sensor-events",
        partition=0,
        offset=seq,
        stream_seq=seq,
    )


def test_crash_after_db_write_before_offset_commit_produces_identical_table() -> None:
    sink = FakeTransactionalSink()
    proc1 = StreamProcessor(window_size_seconds=60, allowed_lateness_seconds=30, sink=sink)

    batch_1 = [
        _msg(
            json.dumps(
                {
                    "event_id": "e1",
                    "event_time": "2026-12-20T12:00:10Z",
                    "entity_id": "station-baku",
                    "temperature_c": 10.0,
                }
            ),
            0,
        ),
        _msg("{malformed_burst_1", 1),
        _msg("{malformed_burst_2", 2),
        _msg(
            json.dumps(
                {
                    "event_id": "e2",
                    "event_time": "2026-12-20T12:00:30Z",
                    "entity_id": "station-baku",
                    "temperature_c": 14.0,
                }
            ),
            3,
        ),
    ]

    # DB write succeeds, then consumer process is killed BEFORE Kafka offset commit!
    proc1.process_and_persist_messages(batch_1)
    snapshot_after_first_write = dict(sink.windows)
    assert len(sink.dead_letters) == 2

    # Brand-new consumer process starts up, hydrates from DB, and re-consumes batch_1 + new e3
    proc2 = StreamProcessor(window_size_seconds=60, allowed_lateness_seconds=30, sink=sink)
    proc2.process_and_persist_messages(batch_1)

    # Re-processing uncommitted batch_1 leaves window counts, averages, and dead letters IDENTICAL!
    assert sink.windows == snapshot_after_first_write
    assert len(sink.dead_letters) == 2

    # Subsequent event e3 continues aggregating cleanly from count=2 -> count=3
    e3 = _msg(
        json.dumps(
            {
                "event_id": "e3",
                "event_time": "2026-12-20T12:00:50Z",
                "entity_id": "station-baku",
                "temperature_c": 18.0,
            }
        ),
        4,
    )
    proc2.process_and_persist_messages([e3])
    only_win = next(iter(sink.windows.values()))
    assert only_win.event_count == 3
    assert only_win.avg_value == pytest.approx(14.0)


def test_db_commit_failure_rolls_back_in_memory_state_so_retry_succeeds() -> None:
    sink = FakeTransactionalSink()
    proc = StreamProcessor(window_size_seconds=60, allowed_lateness_seconds=30, sink=sink)

    msg = _msg(
        json.dumps(
            {
                "event_id": "e1",
                "event_time": "2026-12-20T12:00:10Z",
                "entity_id": "station-baku",
                "temperature_c": 12.5,
            }
        ),
        0,
    )

    sink.fail_next_commit = True
    with pytest.raises(RuntimeError, match="Simulated database outage"):
        proc.process_and_persist_messages([msg])

    assert len(sink.windows) == 0

    # Retrying the same uncommitted message after DB recovery must NOT treat e1 as already seen!
    proc.process_and_persist_messages([msg])
    assert len(sink.windows) == 1
    only_win = next(iter(sink.windows.values()))
    assert only_win.event_count == 1
    assert only_win.avg_value == pytest.approx(12.5)
