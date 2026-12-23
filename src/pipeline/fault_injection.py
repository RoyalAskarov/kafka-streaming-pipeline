"""Deterministic seeded fault injector for late/out-of-order and malformed stream events."""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path


@dataclass(frozen=True)
class FaultInjectionStats:
    total_emitted: int
    clean_in_order: int
    late_total: int
    late_within_allowance: int
    late_after_allowance: int
    malformed_total: int

    @property
    def late_share(self) -> float:
        return self.late_total / self.total_emitted if self.total_emitted else 0.0

    @property
    def malformed_share(self) -> float:
        return self.malformed_total / self.total_emitted if self.total_emitted else 0.0


def _parse_ts(iso_str: str) -> datetime:
    cleaned = iso_str.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    return datetime.fromisoformat(cleaned).astimezone(timezone.utc)


def _corrupt_event(event: dict[str, object], rng: random.Random, index: int) -> str:
    """Create a deterministic malformed payload covering diverse failure modes."""
    variant = index % 6
    if variant == 0:
        # Truncated broken JSON syntax
        return f'{{"event_id":"{event["event_id"]}","entity_id":"{event["entity_id"]}","temperature_c":'
    if variant == 1:
        # Missing required numeric field
        copy_obj = {k: v for k, v in event.items() if k != "temperature_c"}
        return json.dumps(copy_obj, separators=(",", ":"))
    if variant == 2:
        # Unparseable timestamp
        copy_obj = dict(event)
        copy_obj["event_time"] = "2026-99-99T99:99:99Z"
        return json.dumps(copy_obj, separators=(",", ":"))
    if variant == 3:
        # Non-numeric string in numeric field
        copy_obj = dict(event)
        copy_obj["temperature_c"] = "SENSOR_FAULT_NAN"
        return json.dumps(copy_obj, separators=(",", ":"))
    if variant == 4:
        # Physically impossible sensor spike outside [-60.0, 85.0]
        copy_obj = dict(event)
        copy_obj["temperature_c"] = round(rng.uniform(250.0, 999.0), 2)
        return json.dumps(copy_obj, separators=(",", ":"))
    # Missing entity_id
    copy_obj = {k: v for k, v in event.items() if k != "entity_id"}
    return json.dumps(copy_obj, separators=(",", ":"))


def extract_message_key(raw_line: str) -> str:
    """Extract `entity_id` to use as the Kafka partition key, falling back deterministically."""
    try:
        parsed = json.loads(raw_line)
        if isinstance(parsed, dict):
            entity_id = parsed.get("entity_id")
            if isinstance(entity_id, str) and entity_id.strip():
                return entity_id.strip()
    except json.JSONDecodeError:
        pass
    return "malformed-unkeyed"


def build_faulty_stream(
    clean_events: list[dict[str, object]],
    *,
    seed: int = 42,
    late_rate: float = 0.08,
    malformed_rate: float = 0.02,
    window_size_seconds: int = 60,
    allowed_lateness_seconds: int = 30,
) -> tuple[list[str], FaultInjectionStats]:
    """Deterministically inject late/out-of-order and malformed events into a clean stream.

    Guarantees:
      - Identical `seed` and inputs ALWAYS yield the exact same sequence of raw lines.
      - Default `late_rate=0.08` (>= 5%) holds back selected events and releases them
        after later events for the same entity have advanced event time:
          * Half are delayed within the allowed lateness budget (updating open windows).
          * Half are delayed beyond `window_end + allowed_lateness` (arriving after window closure).
      - Default `malformed_rate=0.02` (>= 1%) corrupts events across 6 schema/syntax fault modes,
        including a contiguous burst of malformed messages mid-stream to verify consumer resilience.
    """
    if not (0.0 <= late_rate < 0.8):
        raise ValueError("late_rate must be in [0.0, 0.8)")
    if not (0.0 <= malformed_rate < 0.8):
        raise ValueError("malformed_rate must be in [0.0, 0.8)")
    if late_rate + malformed_rate >= 0.9:
        raise ValueError("late_rate + malformed_rate must be < 0.9")

    rng = random.Random(seed)
    n = len(clean_events)
    if n == 0:
        return [], FaultInjectionStats(0, 0, 0, 0, 0, 0)

    # Track the latest timestamp available per entity so we only delay events that
    # actually have later events on the same entity to release them.
    max_ts_by_entity: dict[str, datetime] = {}
    for ev in clean_events:
        ent = str(ev["entity_id"])
        ts = _parse_ts(str(ev["event_time"]))
        if ent not in max_ts_by_entity or ts > max_ts_by_entity[ent]:
            max_ts_by_entity[ent] = ts

    # Pre-select exact indices for malformed messages (including a mid-stream burst)
    target_malformed = max(1, round(n * malformed_rate)) if malformed_rate > 0 else 0
    malformed_indices: set[int] = set()
    if target_malformed > 0:
        burst_len = min(8, max(2, target_malformed // 3))
        burst_start = n // 2
        for idx in range(burst_start, min(n, burst_start + burst_len)):
            malformed_indices.add(idx)

        candidates = [i for i in range(n) if i not in malformed_indices]
        remaining = max(0, target_malformed - len(malformed_indices))
        if remaining > 0 and candidates:
            malformed_indices.update(rng.sample(candidates, min(remaining, len(candidates))))

    # Eligible candidates for holding back (must have enough headroom before entity's final event)
    min_headroom = timedelta(seconds=window_size_seconds + allowed_lateness_seconds + 35)
    eligible_late: list[int] = []
    for idx, ev in enumerate(clean_events):
        if idx in malformed_indices:
            continue
        ent = str(ev["entity_id"])
        ts = _parse_ts(str(ev["event_time"]))
        if max_ts_by_entity[ent] - ts >= min_headroom:
            eligible_late.append(idx)

    target_late = max(1, round(n * late_rate)) if late_rate > 0 and eligible_late else 0
    selected_late = set(
        rng.sample(eligible_late, min(target_late, len(eligible_late)))
    ) if target_late > 0 else set()

    # Pending held-back events per entity: list of (release_at_ts, raw_json_str, is_expired_late)
    held_by_entity: dict[str, list[tuple[datetime, str, bool]]] = {}

    output_lines: list[str] = []
    clean_count = 0
    late_within_count = 0
    late_expired_count = 0
    malformed_count = 0
    late_seq = 0

    for idx, ev in enumerate(clean_events):
        if idx in malformed_indices:
            output_lines.append(_corrupt_event(ev, rng, malformed_count))
            malformed_count += 1
            continue

        ent = str(ev["entity_id"])
        ts = _parse_ts(str(ev["event_time"]))
        serialized = json.dumps(ev, separators=(",", ":"))

        if idx in selected_late:
            # Compute target tumbling window end for this event
            epoch_sec = int(ts.timestamp())
            win_start_sec = (epoch_sec // window_size_seconds) * window_size_seconds
            win_end = datetime.fromtimestamp(win_start_sec + window_size_seconds, tz=timezone.utc)

            # Alternate deterministically between within-allowance out-of-order and expired-window late
            make_expired = (late_seq % 2 == 1)
            late_seq += 1

            if make_expired:
                # Release strictly AFTER watermark passes win_end (T_max >= win_end + allowed_lateness)
                extra_sec = rng.uniform(5.0, 45.0)
                release_ts = win_end + timedelta(seconds=allowed_lateness_seconds + extra_sec)
            else:
                # Release out-of-order (after ts + 8s) but strictly BEFORE win_end + allowed_lateness
                upper_bound = win_end + timedelta(seconds=max(1.0, allowed_lateness_seconds - 4.0))
                lower_bound = min(ts + timedelta(seconds=8.0), upper_bound)
                release_ts = lower_bound + timedelta(
                    seconds=rng.uniform(0.0, max(0.0, (upper_bound - lower_bound).total_seconds()))
                )

            held_by_entity.setdefault(ent, []).append((release_ts, serialized, make_expired))
            continue

        # Emit normal in-order event first (advancing entity's observed event time)
        output_lines.append(serialized)
        clean_count += 1

        # Check if advancing `ts` releases any held-back late events for this entity
        pending = held_by_entity.get(ent)
        if pending:
            still_waiting: list[tuple[datetime, str, bool]] = []
            for release_ts, delayed_json, is_expired in pending:
                if ts >= release_ts:
                    output_lines.append(delayed_json)
                    if is_expired:
                        late_expired_count += 1
                    else:
                        late_within_count += 1
                else:
                    still_waiting.append((release_ts, delayed_json, is_expired))
            held_by_entity[ent] = still_waiting

    # Flush any remaining held items at stream end so zero source events are lost
    for ent in sorted(held_by_entity.keys()):
        for _, delayed_json, is_expired in held_by_entity[ent]:
            output_lines.append(delayed_json)
            if is_expired:
                late_expired_count += 1
            else:
                late_within_count += 1

    stats = FaultInjectionStats(
        total_emitted=len(output_lines),
        clean_in_order=clean_count,
        late_total=late_within_count + late_expired_count,
        late_within_allowance=late_within_count,
        late_after_allowance=late_expired_count,
        malformed_total=malformed_count,
    )
    return output_lines, stats


def write_replay_stream(lines: list[str], output_path: str | Path) -> Path:
    """Save the exact raw replay stream (one message payload per line) to disk."""
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for line in lines:
            handle.write(line + "\n")
    return path


def read_replay_stream(input_path: str | Path) -> list[str]:
    """Read raw message payload lines from a replay stream file."""
    path = Path(input_path)
    with path.open("r", encoding="utf-8") as handle:
        return [line.rstrip("\r\n") for line in handle]
