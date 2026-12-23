"""Pure event validation and dead-letter classification logic (broker- and DB-independent)."""

from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime, timezone

from pipeline.models import DeadLetterRecord, SensorEvent, ValidationResult

REQUIRED_FIELDS: tuple[str, ...] = (
    "event_id",
    "event_time",
    "entity_id",
    "temperature_c",
)

# Physically plausible environmental/industrial weather station bounds in Celsius
MIN_TEMPERATURE_C: float = -60.0
MAX_TEMPERATURE_C: float = 85.0


def compute_message_fingerprint(
    raw_text: str,
    stream_seq: str | int | None = None,
) -> str:
    """Compute a deterministic SHA-256 fingerprint for idempotent dead-letter storage."""
    prefix = f"seq:{stream_seq}|" if stream_seq is not None else "raw|"
    digest = hashlib.sha256((prefix + raw_text).encode("utf-8", errors="replace"))
    return digest.hexdigest()


def _parse_iso_utc(raw_ts: object) -> datetime | None:
    """Parse an ISO-8601 timestamp string into a timezone-aware UTC datetime."""
    if not isinstance(raw_ts, str):
        return None
    cleaned = raw_ts.strip()
    if not cleaned:
        return None
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        # Reject ambiguous naive timestamps without timezone offset
        return None
    return parsed.astimezone(timezone.utc)


def validate_raw_message(
    raw_payload: bytes | str | None,
    *,
    stream_seq: str | int | None = None,
    kafka_topic: str | None = None,
    kafka_partition: int | None = None,
    kafka_offset: int | None = None,
) -> ValidationResult:
    """Validate a raw message payload and return either a SensorEvent or a DeadLetterRecord."""

    def fail(raw_text: str, reason: str) -> ValidationResult:
        fingerprint = compute_message_fingerprint(raw_text, stream_seq=stream_seq)
        return ValidationResult(
            is_valid=False,
            dead_letter=DeadLetterRecord(
                message_fingerprint=fingerprint,
                raw_payload=raw_text,
                error_reason=reason,
                kafka_topic=kafka_topic,
                kafka_partition=kafka_partition,
                kafka_offset=kafka_offset,
            ),
        )

    if raw_payload is None:
        return fail("", "EMPTY_PAYLOAD: message body is null")

    if isinstance(raw_payload, bytes):
        try:
            raw_text = raw_payload.decode("utf-8")
        except UnicodeDecodeError as exc:
            safe_repr = raw_payload.decode("utf-8", errors="replace")
            return fail(safe_repr, f"DECODE_ERROR: invalid UTF-8 bytes ({exc.reason})")
    elif isinstance(raw_payload, str):
        raw_text = raw_payload
    else:
        return fail(str(raw_payload), "INVALID_PAYLOAD_TYPE: expected bytes or str")

    if not raw_text.strip():
        return fail(raw_text, "EMPTY_PAYLOAD: message body is empty or whitespace")

    try:
        data = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        return fail(raw_text, f"MALFORMED_JSON: {exc.msg} at pos {exc.pos}")

    if not isinstance(data, dict):
        return fail(
            raw_text,
            f"NON_OBJECT_JSON: expected JSON object, got {type(data).__name__}",
        )

    for field_name in REQUIRED_FIELDS:
        if field_name not in data or data[field_name] is None:
            return fail(raw_text, f"MISSING_FIELD: required field '{field_name}' is missing")

    raw_event_id = data["event_id"]
    if not isinstance(raw_event_id, str) or not raw_event_id.strip():
        return fail(raw_text, "INVALID_EVENT_ID: 'event_id' must be a non-empty string")

    raw_entity_id = data["entity_id"]
    if not isinstance(raw_entity_id, str) or not raw_entity_id.strip():
        return fail(raw_text, "INVALID_ENTITY_ID: 'entity_id' must be a non-empty string")

    event_time = _parse_iso_utc(data["event_time"])
    if event_time is None:
        return fail(
            raw_text,
            "INVALID_TIMESTAMP: 'event_time' must be a timezone-aware ISO-8601 timestamp",
        )

    raw_temp = data["temperature_c"]
    # Note: in Python bool is a subclass of int, so reject booleans explicitly
    if isinstance(raw_temp, bool) or not isinstance(raw_temp, (int, float)):
        return fail(
            raw_text,
            "INVALID_NUMERIC_FIELD: 'temperature_c' must be a finite number",
        )

    temp_value = float(raw_temp)
    if not math.isfinite(temp_value):
        return fail(
            raw_text,
            "NON_FINITE_VALUE: 'temperature_c' cannot be NaN or Infinity",
        )

    if temp_value < MIN_TEMPERATURE_C or temp_value > MAX_TEMPERATURE_C:
        return fail(
            raw_text,
            f"OUT_OF_RANGE_VALUE: 'temperature_c'={temp_value} outside "
            f"[{MIN_TEMPERATURE_C}, {MAX_TEMPERATURE_C}]",
        )

    return ValidationResult(
        is_valid=True,
        event=SensorEvent(
            event_id=raw_event_id.strip(),
            event_time=event_time,
            entity_id=raw_entity_id.strip(),
            temperature_c=temp_value,
        ),
    )
