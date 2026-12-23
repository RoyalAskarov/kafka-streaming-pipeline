"""Unit tests for telemetry source generation and deterministic seeded fault injection."""

from __future__ import annotations

from pipeline.fault_injection import build_faulty_stream, extract_message_key
from pipeline.source import generate_source_events
from pipeline.validation import validate_raw_message
from pipeline.windowing import TumblingWindowEngine


def test_clean_source_preserves_monotonic_per_entity_order() -> None:
    events = generate_source_events(duration_seconds=600, step_seconds=10, seed=2026)
    assert len(events) == 600  # 60 ticks * 10 stations

    last_ts_by_entity: dict[str, str] = {}
    seen_ids: set[str] = set()
    for ev in events:
        ev_id = str(ev["event_id"])
        ent = str(ev["entity_id"])
        ts = str(ev["event_time"])
        assert ev_id not in seen_ids
        seen_ids.add(ev_id)
        if ent in last_ts_by_entity:
            assert ts > last_ts_by_entity[ent]
        last_ts_by_entity[ent] = ts


def test_same_seed_always_produces_identical_stream() -> None:
    clean = generate_source_events(duration_seconds=900, step_seconds=6, seed=101)

    stream_a, stats_a = build_faulty_stream(clean, seed=42, late_rate=0.08, malformed_rate=0.02)
    stream_b, stats_b = build_faulty_stream(clean, seed=42, late_rate=0.08, malformed_rate=0.02)
    stream_diff, _ = build_faulty_stream(clean, seed=99, late_rate=0.08, malformed_rate=0.02)

    assert stream_a == stream_b
    assert stats_a == stats_b
    assert stream_a != stream_diff


def test_default_fault_shares_and_window_outcomes_meet_assignment_spec() -> None:
    # Default settings must produce >= 5% late and >= 1% malformed,
    # and some late events must arrive within allowance while some arrive AFTER closure!
    clean = generate_source_events(duration_seconds=1800, step_seconds=6, seed=2026)
    lines, stats = build_faulty_stream(
        clean,
        seed=42,
        late_rate=0.08,
        malformed_rate=0.02,
        window_size_seconds=60,
        allowed_lateness_seconds=30,
    )

    assert stats.total_emitted == len(clean)
    assert stats.late_share >= 0.05
    assert stats.malformed_share >= 0.01
    assert stats.late_within_allowance > 0
    assert stats.late_after_allowance > 0

    # Feed the entire generated stream through our pure-Python validator + windowing engine
    engine = TumblingWindowEngine(window_size_seconds=60, allowed_lateness_seconds=30)
    dead_letters = 0
    late_expired = 0
    out_of_order_accepted = 0
    in_order_accepted = 0

    for seq, raw_line in enumerate(lines):
        key = extract_message_key(raw_line)
        assert isinstance(key, str) and len(key) > 0

        val = validate_raw_message(raw_line, stream_seq=seq)
        if not val.is_valid:
            dead_letters += 1
            continue

        assert val.event is not None
        decision = engine.process_event(val.event)
        if decision.status == "LATE":
            late_expired += 1
        elif decision.status == "AGGREGATED":
            if decision.is_out_of_order:
                out_of_order_accepted += 1
            else:
                in_order_accepted += 1

    assert dead_letters == stats.malformed_total
    assert dead_letters / len(lines) >= 0.01
    assert (out_of_order_accepted + late_expired) / len(lines) >= 0.05
    assert out_of_order_accepted > 0
    assert late_expired > 0
    assert in_order_accepted > 0
