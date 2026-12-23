"""Independent Pandas verification script comparing replay file ground truth against PostgreSQL.

Recomputes validation, per-entity event-time watermarks, allowed-lateness filtering, and
tumbling window counts/averages strictly with Pandas — without calling the pipeline's
windowing or validation modules — and verifies exact agreement with PostgreSQL tables.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from pipeline.config import PipelineSettings, PostgresSettings


@dataclass(frozen=True)
class PandasGroundTruth:
    windows_df: pd.DataFrame
    total_lines: int
    valid_unique_count: int
    aggregated_event_count: int
    late_event_count: int
    dead_letter_count: int


def _independent_row_parse(raw_line: str) -> dict[str, object]:
    """Parse one raw JSONL line independently without importing pipeline.validation."""
    stripped = raw_line.strip()
    if not stripped:
        return {"is_structurally_valid": False}
    try:
        obj = json.loads(stripped)
    except json.JSONDecodeError:
        return {"is_structurally_valid": False}

    if not isinstance(obj, dict):
        return {"is_structurally_valid": False}

    ev_id = obj.get("event_id")
    ent_id = obj.get("entity_id")
    ev_time = obj.get("event_time")
    temp = obj.get("temperature_c")

    if not isinstance(ev_id, str) or not ev_id.strip():
        return {"is_structurally_valid": False}
    if not isinstance(ent_id, str) or not ent_id.strip():
        return {"is_structurally_valid": False}
    if not isinstance(ev_time, str) or not ev_time.strip():
        return {"is_structurally_valid": False}

    # Reject naive timestamps lacking explicit UTC / offset designator
    ts_clean = ev_time.strip()
    has_tz = ts_clean.endswith("Z") or ("+" in ts_clean[10:]) or ("-" in ts_clean[10:])
    if not has_tz:
        return {"is_structurally_valid": False}

    if isinstance(temp, bool) or not isinstance(temp, (int, float)):
        return {"is_structurally_valid": False}
    temp_f = float(temp)
    if not math.isfinite(temp_f) or temp_f < -60.0 or temp_f > 85.0:
        return {"is_structurally_valid": False}

    return {
        "is_structurally_valid": True,
        "event_id": ev_id.strip(),
        "entity_id": ent_id.strip(),
        "event_time_raw": ts_clean,
        "temperature_c": temp_f,
    }


def compute_expected_with_pandas(
    replay_path: str | Path,
    *,
    window_size_seconds: int,
    allowed_lateness_seconds: int,
) -> PandasGroundTruth:
    """Recompute tumbling window counts/averages, late events, and dead letters via Pandas."""
    lines = Path(replay_path).read_text(encoding="utf-8").splitlines()
    total_lines = len(lines)

    parsed_rows = [_independent_row_parse(line) for line in lines]
    raw_df = pd.DataFrame(parsed_rows)

    if raw_df.empty:
        empty_win = pd.DataFrame(
            columns=["window_start", "window_end", "entity_id", "event_count", "avg_value"]
        )
        return PandasGroundTruth(empty_win, 0, 0, 0, 0, 0)

    valid_mask = raw_df["is_structurally_valid"].fillna(False).astype(bool)
    struct_valid_df = raw_df.loc[valid_mask].copy()

    # Parse ISO-8601 timestamps with Pandas; invalid dates coerce to NaT -> dead letters
    struct_valid_df["event_time"] = pd.to_datetime(
        struct_valid_df["event_time_raw"],
        format="ISO8601",
        utc=True,
        errors="coerce",
    )
    ts_ok_mask = struct_valid_df["event_time"].notna()
    valid_df = struct_valid_df.loc[ts_ok_mask].copy()

    dead_letter_count = total_lines - len(valid_df)

    # Deduplicate by event_id preserving first arrival order
    valid_df = valid_df.drop_duplicates(subset=["event_id"], keep="first").reset_index(drop=True)
    valid_unique_count = len(valid_df)

    # Vectorized tumbling window assignment and per-entity running watermark
    valid_df["window_start"] = valid_df["event_time"].dt.floor(f"{window_size_seconds}s")
    valid_df["window_end"] = valid_df["window_start"] + pd.Timedelta(seconds=window_size_seconds)
    valid_df["max_event_time"] = valid_df.groupby("entity_id")["event_time"].cummax()
    valid_df["watermark"] = valid_df["max_event_time"] - pd.Timedelta(
        seconds=allowed_lateness_seconds
    )
    valid_df["is_window_closed"] = valid_df["window_end"] <= valid_df["watermark"]

    late_df = valid_df.loc[valid_df["is_window_closed"]]
    accepted_df = valid_df.loc[~valid_df["is_window_closed"]]

    windows_df = (
        accepted_df.groupby(["window_start", "window_end", "entity_id"], as_index=False)
        .agg(
            event_count=("temperature_c", "count"),
            avg_value=("temperature_c", "mean"),
        )
        .sort_values(["window_start", "entity_id"])
        .reset_index(drop=True)
    )
    windows_df["event_count"] = windows_df["event_count"].astype("int64")
    windows_df["avg_value"] = windows_df["avg_value"].astype("float64")

    return PandasGroundTruth(
        windows_df=windows_df,
        total_lines=total_lines,
        valid_unique_count=valid_unique_count,
        aggregated_event_count=len(accepted_df),
        late_event_count=len(late_df),
        dead_letter_count=dead_letter_count,
    )


def fetch_postgres_results(
    pg_cfg: PostgresSettings,
) -> tuple[pd.DataFrame, int, int]:
    """Fetch materialized window_aggregates, late_events count, and dead_letter_events count."""
    import psycopg

    with psycopg.connect(pg_cfg.conninfo) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT window_start, window_end, entity_id, event_count, avg_value
                FROM window_aggregates
                ORDER BY window_start, entity_id
                """
            )
            rows = cur.fetchall()

            cur.execute("SELECT COUNT(*) FROM late_events")
            late_count_row = cur.fetchone()
            late_count = int(late_count_row[0]) if late_count_row else 0

            cur.execute("SELECT COUNT(*) FROM dead_letter_events")
            dl_count_row = cur.fetchone()
            dl_count = int(dl_count_row[0]) if dl_count_row else 0

    pg_df = pd.DataFrame(
        rows,
        columns=["window_start", "window_end", "entity_id", "event_count", "avg_value"],
    )
    if not pg_df.empty:
        pg_df["window_start"] = pd.to_datetime(pg_df["window_start"], utc=True)
        pg_df["window_end"] = pd.to_datetime(pg_df["window_end"], utc=True)
        pg_df["event_count"] = pg_df["event_count"].astype("int64")
        pg_df["avg_value"] = pg_df["avg_value"].astype("float64")
        pg_df = pg_df.sort_values(["window_start", "entity_id"]).reset_index(drop=True)

    return pg_df, late_count, dl_count


def verify_against_postgres(
    replay_path: str | Path,
    pg_cfg: PostgresSettings,
    *,
    window_size_seconds: int,
    allowed_lateness_seconds: int,
    wait_for_completion_seconds: float = 30.0,
) -> bool:
    """Wait until consumer finishes draining the replay stream, then assert exact Pandas match."""
    import time

    truth = compute_expected_with_pandas(
        replay_path,
        window_size_seconds=window_size_seconds,
        allowed_lateness_seconds=allowed_lateness_seconds,
    )

    deadline = time.monotonic() + wait_for_completion_seconds
    pg_df = pd.DataFrame()
    pg_late = 0
    pg_dl = 0

    while True:
        pg_df, pg_late, pg_dl = fetch_postgres_results(pg_cfg)
        pg_agg_events = int(pg_df["event_count"].sum()) if not pg_df.empty else 0
        total_accounted = pg_agg_events + pg_late + pg_dl
        if total_accounted >= truth.total_lines or time.monotonic() >= deadline:
            break
        time.sleep(0.5)

    pg_agg_events = int(pg_df["event_count"].sum()) if not pg_df.empty else 0

    print("=" * 72)
    print("PANDAS vs POSTGRESQL INDEPENDENT VERIFICATION REPORT")
    print("=" * 72)
    print(f"Replay file             : {replay_path} ({truth.total_lines} raw messages)")
    print(
        f"Window parameters       : window={window_size_seconds}s, "
        f"allowed_lateness={allowed_lateness_seconds}s"
    )
    print("-" * 72)
    print(f"{'Metric':<34} | {'Pandas Expected':>15} | {'PostgreSQL Actual':>17}")
    print("-" * 72)
    print(f"{'Distinct (window, entity) rows':<34} | {len(truth.windows_df):>15} | {len(pg_df):>17}")
    print(f"{'Aggregated in-window events':<34} | {truth.aggregated_event_count:>15} | {pg_agg_events:>17}")
    print(f"{'Expired-window late_events':<34} | {truth.late_event_count:>15} | {pg_late:>17}")
    print(f"{'Malformed dead_letter_events':<34} | {truth.dead_letter_count:>15} | {pg_dl:>17}")
    print("-" * 72)

    errors: list[str] = []
    if pg_late != truth.late_event_count:
        errors.append(
            f"late_events mismatch: expected {truth.late_event_count}, got {pg_late}"
        )
    if pg_dl != truth.dead_letter_count:
        errors.append(
            f"dead_letter_events mismatch: expected {truth.dead_letter_count}, got {pg_dl}"
        )

    merged = pd.merge(
        truth.windows_df,
        pg_df,
        on=["window_start", "entity_id"],
        how="outer",
        suffixes=("_pandas", "_postgres"),
        indicator=True,
    )

    missing_in_pg = merged[merged["_merge"] == "left_only"]
    extra_in_pg = merged[merged["_merge"] == "right_only"]
    both = merged[merged["_merge"] == "both"].copy()

    if not missing_in_pg.empty:
        errors.append(f"{len(missing_in_pg)} expected windows missing in PostgreSQL")
    if not extra_in_pg.empty:
        errors.append(f"{len(extra_in_pg)} unexpected extra windows found in PostgreSQL")

    if not both.empty:
        count_mismatches = both[both["event_count_pandas"] != both["event_count_postgres"]]
        avg_mismatches = both[
            (both["avg_value_pandas"] - both["avg_value_postgres"]).abs() > 1e-6
        ]
        if not count_mismatches.empty:
            errors.append(f"{len(count_mismatches)} windows have mismatched event_count")
        if not avg_mismatches.empty:
            errors.append(f"{len(avg_mismatches)} windows have mismatched avg_value (>1e-6)")

    if errors:
        print("VERIFICATION FAILED:")
        for err in errors:
            print(f"  [X] {err}")
        return False

    max_avg_diff = (
        float((both["avg_value_pandas"] - both["avg_value_postgres"]).abs().max())
        if not both.empty
        else 0.0
    )
    print(
        f"VERIFICATION PASSED: 100% exact match across all {len(truth.windows_df)} windows "
        f"(max |avg_diff| = {max_avg_diff:.2e})."
    )
    print("=" * 72)
    return True


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Verify PostgreSQL tumbling window results against Pandas ground truth."
    )
    parser.add_argument(
        "--replay-file",
        default=None,
        help="Path to replay_stream.jsonl (defaults to REPLAY_STREAM_PATH)",
    )
    parser.add_argument(
        "--wait-seconds",
        type=float,
        default=30.0,
        help="Max seconds to wait for consumer to finish draining (default: 30)",
    )
    args = parser.parse_args()

    pipeline_cfg = PipelineSettings.from_env()
    pg_cfg = PostgresSettings.from_env()
    replay_file = args.replay_file or pipeline_cfg.replay_stream_path

    ok = verify_against_postgres(
        replay_file,
        pg_cfg,
        window_size_seconds=pipeline_cfg.window_size_seconds,
        allowed_lateness_seconds=pipeline_cfg.allowed_lateness_seconds,
        wait_for_completion_seconds=args.wait_seconds,
    )
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
