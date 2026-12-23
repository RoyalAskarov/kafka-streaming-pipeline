"""Unit tests for custom tumbling window aggregation, watermarks, and lateness handling."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from pipeline.models import SensorEvent
from pipeline.windowing import TumblingWindowEngine


def _evt(
    event_id: str,
    iso_time: str,
    temp: float,
    entity_id: str = "sensor-01",
) -> SensorEvent:
    ts = datetime.fromisoformat(iso_time.replace("Z", "+00:00")).astimezone(timezone.utc)
    return SensorEvent(
        event_id=event_id,
        event_time=ts,
        entity_id=entity_id,
        temperature_c=temp,
    )


def test_tumbling_window_assignment_and_aggregation() -> None:
    engine = TumblingWindowEngine(window_size_seconds=60, allowed_lateness_seconds=30)

    d1 = engine.process_event(_evt("e1", "2026-12-20T10:00:05Z", 20.0))
    d2 = engine.process_event(_evt("e2", "2026-12-20T10:00:59Z", 24.0))
    # 10:01:00 belongs to the NEXT window [10:01:00, 10:02:00)
    d3 = engine.process_event(_evt("e3", "2026-12-20T10:01:00Z", 30.0))

    assert d1.status == "AGGREGATED"
    assert d2.status == "AGGREGATED"
    assert d2.aggregate is not None
    assert d2.aggregate.event_count == 2
    assert d2.aggregate.avg_value == pytest.approx(22.0)

    assert d3.status == "AGGREGATED"
    assert d3.aggregate is not None
    assert d3.aggregate.window_start == datetime(2026, 12, 20, 10, 1, 0, tzinfo=timezone.utc)
    assert d3.aggregate.event_count == 1
    assert d3.aggregate.avg_value == pytest.approx(30.0)


def test_out_of_order_event_within_allowed_lateness_updates_window() -> None:
    # Student ID M2026200724 parameters: 60s window, 30s allowed lateness
    engine = TumblingWindowEngine(window_size_seconds=60, allowed_lateness_seconds=30)

    # Window [10:00:00, 10:01:00) gets first event
    engine.process_event(_evt("e1", "2026-12-20T10:00:10Z", 10.0))
    # Stream advances to 10:01:29 -> watermark = 10:00:59 (< 10:01:00 window_end -> STILL OPEN!)
    engine.process_event(_evt("e2", "2026-12-20T10:01:29Z", 50.0))

    # Late event for [10:00:00, 10:01:00) arrives within the 30s allowance
    late_ok = engine.process_event(_evt("e3", "2026-12-20T10:00:40Z", 20.0))

    assert late_ok.status == "AGGREGATED"
    assert late_ok.is_out_of_order is True
    assert late_ok.aggregate is not None
    assert late_ok.aggregate.event_count == 2
    assert late_ok.aggregate.avg_value == pytest.approx(15.0)


def test_late_event_after_window_closed_routed_to_late_events() -> None:
    engine = TumblingWindowEngine(window_size_seconds=60, allowed_lateness_seconds=30)

    engine.process_event(_evt("e1", "2026-12-20T10:00:10Z", 18.0))
    # Stream advances to exactly 10:01:30 -> watermark = 10:01:00 == window_end -> CLOSED!
    engine.process_event(_evt("e2", "2026-12-20T10:01:30Z", 25.0))

    assert engine.is_window_closed(
        "sensor-01",
        datetime(2026, 12, 20, 10, 1, 0, tzinfo=timezone.utc),
    )

    # Event for [10:00:00, 10:01:00) arrives after closure
    too_late = engine.process_event(_evt("e3", "2026-12-20T10:00:55Z", 99.0))

    assert too_late.status == "LATE"
    assert too_late.aggregate is None
    assert too_late.late_record is not None
    assert too_late.late_record.event_id == "e3"
    assert too_late.late_record.lateness_seconds == pytest.approx(30.0)

    # Verify closed window [10:00:00, 10:01:00) was NOT polluted by the too-late event
    aggregates = {
        (a.window_start, a.entity_id): a for a in engine.all_aggregates()
    }
    first_win = aggregates[(datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc), "sensor-01")]
    assert first_win.event_count == 1
    assert first_win.avg_value == pytest.approx(18.0)


def test_per_entity_watermarks_are_independent_and_duplicates_are_idempotent() -> None:
    engine = TumblingWindowEngine(window_size_seconds=60, allowed_lateness_seconds=30)

    # sensor-01 advances far ahead in event time
    engine.process_event(_evt("s1-1", "2026-12-20T10:05:00Z", 20.0, entity_id="sensor-01"))
    # sensor-02 still at 10:00:15 -> its [10:00, 10:01) window must still be open!
    d_s2 = engine.process_event(_evt("s2-1", "2026-12-20T10:00:15Z", 12.0, entity_id="sensor-02"))
    assert d_s2.status == "AGGREGATED"

    # Re-processing duplicate s2-1 (e.g. redelivery after crash before offset commit)
    dup = engine.process_event(_evt("s2-1", "2026-12-20T10:00:15Z", 12.0, entity_id="sensor-02"))
    assert dup.status == "DUPLICATE"
    assert dup.aggregate is not None
    assert dup.aggregate.event_count == 1
    assert dup.aggregate.avg_value == pytest.approx(12.0)


def test_state_hydration_restores_crash_recovery_continuity() -> None:
    engine_before_crash = TumblingWindowEngine(window_size_seconds=60, allowed_lateness_seconds=30)
    engine_before_crash.process_event(_evt("e1", "2026-12-20T10:00:10Z", 10.0))
    engine_before_crash.process_event(_evt("e2", "2026-12-20T10:01:35Z", 20.0))

    # Simulate new consumer process hydrating persisted PostgreSQL state
    recovered = TumblingWindowEngine(window_size_seconds=60, allowed_lateness_seconds=30)
    recovered.hydrate_state(
        aggregates=engine_before_crash.all_aggregates(),
        watermarks={"sensor-01": datetime(2026, 12, 20, 10, 1, 35, tzinfo=timezone.utc)},
        seen_event_ids={"e1", "e2"},
    )

    # Redelivered e1 is ignored; new e3 in [10:01, 10:02) updates count from 1 -> 2;
    # late e4 in [10:00, 10:01) is still detected as LATE because watermark survived restart!
    assert recovered.process_event(_evt("e1", "2026-12-20T10:00:10Z", 10.0)).status == "DUPLICATE"
    d3 = recovered.process_event(_evt("e3", "2026-12-20T10:01:40Z", 30.0))
    assert d3.status == "AGGREGATED"
    assert d3.aggregate is not None and d3.aggregate.event_count == 2
    assert d3.aggregate.avg_value == pytest.approx(25.0)

    d4 = recovered.process_event(_evt("e4", "2026-12-20T10:00:20Z", 99.0))
    assert d4.status == "LATE"
