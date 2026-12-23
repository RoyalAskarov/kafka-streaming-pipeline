"""Unit tests proving Pandas independent recomputation matches pure-Python windowing 100%."""

from __future__ import annotations

from pathlib import Path

import pytest

from pipeline.validation import validate_raw_message
from pipeline.verify import compute_expected_with_pandas
from pipeline.windowing import TumblingWindowEngine


def test_pandas_ground_truth_matches_pure_python_engine_on_canonical_replay_file() -> None:
    replay_path = Path("data/replay_stream.jsonl")
    assert replay_path.exists()

    truth = compute_expected_with_pandas(
        replay_path,
        window_size_seconds=60,
        allowed_lateness_seconds=30,
    )

    engine = TumblingWindowEngine(window_size_seconds=60, allowed_lateness_seconds=30)
    lines = replay_path.read_text(encoding="utf-8").splitlines()
    py_dead_letters = 0
    py_late = 0
    py_aggregated = 0

    for seq, line in enumerate(lines):
        val = validate_raw_message(line, stream_seq=seq)
        if not val.is_valid:
            py_dead_letters += 1
            continue
        assert val.event is not None
        decision = engine.process_event(val.event)
        if decision.status == "LATE":
            py_late += 1
        elif decision.status == "AGGREGATED":
            py_aggregated += 1

    assert truth.total_lines == 3000
    assert truth.dead_letter_count == py_dead_letters == 60
    assert truth.late_event_count == py_late
    assert truth.late_event_count > 100
    assert truth.aggregated_event_count == py_aggregated
    assert truth.aggregated_event_count + truth.late_event_count + truth.dead_letter_count == 3000

    py_aggs = engine.all_aggregates()
    assert len(truth.windows_df) == len(py_aggs)

    for row, agg in zip(truth.windows_df.itertuples(index=False), py_aggs):
        assert row.window_start.to_pydatetime() == agg.window_start
        assert row.entity_id == agg.entity_id
        assert int(row.event_count) == agg.event_count
        assert float(row.avg_value) == pytest.approx(agg.avg_value, abs=1e-9)
