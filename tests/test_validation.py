"""Unit tests for raw event validation and dead-letter classification."""

from __future__ import annotations

import json
from datetime import timezone

import pytest

from pipeline.config import derive_window_parameters
from pipeline.validation import validate_raw_message


def test_student_id_parameter_derivation() -> None:
    # Royal Askarov's Student ID: M2026200724 -> 2026200724 % 3 == 1 -> (60s, 30s)
    window_sec, lateness_sec = derive_window_parameters("M2026200724")
    assert window_sec == 60
    assert lateness_sec == 30

    assert derive_window_parameters("300") == (30, 10)
    assert derive_window_parameters("301") == (60, 30)
    assert derive_window_parameters("302") == (120, 60)


def test_valid_event_parses_successfully() -> None:
    payload = json.dumps(
        {
            "event_id": "evt-001",
            "event_time": "2026-12-20T12:00:15Z",
            "entity_id": "sensor-01",
            "temperature_c": 21.5,
        }
    ).encode("utf-8")

    result = validate_raw_message(payload, stream_seq=1)
    assert result.is_valid is True
    assert result.dead_letter is None
    assert result.event is not None
    assert result.event.event_id == "evt-001"
    assert result.event.entity_id == "sensor-01"
    assert result.event.temperature_c == pytest.approx(21.5)
    assert result.event.event_time.tzinfo == timezone.utc


@pytest.mark.parametrize(
    ("raw_input", "expected_reason_prefix"),
    [
        (None, "EMPTY_PAYLOAD"),
        ("", "EMPTY_PAYLOAD"),
        ("   \n  ", "EMPTY_PAYLOAD"),
        (b"\xff\xfe\x00", "DECODE_ERROR"),
        ("{corrupted json", "MALFORMED_JSON"),
        ('["list", "not", "object"]', "NON_OBJECT_JSON"),
        (
            '{"event_time":"2026-12-20T12:00:00Z","entity_id":"s1","temperature_c":10.0}',
            "MISSING_FIELD",
        ),
        (
            '{"event_id":"","event_time":"2026-12-20T12:00:00Z","entity_id":"s1","temperature_c":10.0}',
            "INVALID_EVENT_ID",
        ),
        (
            '{"event_id":"e1","event_time":"not-a-timestamp","entity_id":"s1","temperature_c":10.0}',
            "INVALID_TIMESTAMP",
        ),
        (
            '{"event_id":"e1","event_time":"2026-12-20T12:00:00","entity_id":"s1","temperature_c":10.0}',
            "INVALID_TIMESTAMP",
        ),
        (
            '{"event_id":"e1","event_time":"2026-12-20T12:00:00Z","entity_id":"s1","temperature_c":"hot"}',
            "INVALID_NUMERIC_FIELD",
        ),
        (
            '{"event_id":"e1","event_time":"2026-12-20T12:00:00Z","entity_id":"s1","temperature_c":true}',
            "INVALID_NUMERIC_FIELD",
        ),
        (
            '{"event_id":"e1","event_time":"2026-12-20T12:00:00Z","entity_id":"s1","temperature_c":999.9}',
            "OUT_OF_RANGE_VALUE",
        ),
    ],
)
def test_invalid_payloads_produce_dead_letters(
    raw_input: bytes | str | None,
    expected_reason_prefix: str,
) -> None:
    result = validate_raw_message(raw_input, stream_seq=42)
    assert result.is_valid is False
    assert result.event is None
    assert result.dead_letter is not None
    assert result.dead_letter.error_reason.startswith(expected_reason_prefix)
    assert len(result.dead_letter.message_fingerprint) == 64


def test_burst_of_malformed_messages_never_raises_and_preserves_distinct_sequences() -> None:
    burst = ["{bad_json"] * 25
    results = [
        validate_raw_message(msg, stream_seq=idx) for idx, msg in enumerate(burst)
    ]
    assert all(not r.is_valid and r.dead_letter is not None for r in results)
    fingerprints = {r.dead_letter.message_fingerprint for r in results if r.dead_letter}
    assert len(fingerprints) == 25

    # Re-validating the exact same sequence number yields the exact same fingerprint (idempotent)
    again = validate_raw_message("{bad_json", stream_seq=0)
    assert again.dead_letter is not None
    assert again.dead_letter.message_fingerprint == results[0].dead_letter.message_fingerprint
