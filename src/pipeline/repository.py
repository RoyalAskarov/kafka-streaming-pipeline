"""PostgreSQL safe-sink repository with atomic batch upserts and state recovery."""

from __future__ import annotations

import logging
import time
from datetime import datetime
from pathlib import Path

import psycopg

from pipeline.config import PostgresSettings
from pipeline.models import WindowAggregate
from pipeline.processor import RecoveryState, SinkBatch

logger = logging.getLogger("pipeline.repository")

UPSERT_WINDOW_SQL = """
INSERT INTO window_aggregates (
    window_start, window_end, entity_id, event_count, sum_value, avg_value, updated_at
)
VALUES (%s, %s, %s, %s, %s, %s, NOW())
ON CONFLICT (window_start, entity_id) DO UPDATE SET
    event_count = EXCLUDED.event_count,
    sum_value   = EXCLUDED.sum_value,
    avg_value   = EXCLUDED.avg_value,
    updated_at  = NOW();
"""

INSERT_LATE_EVENT_SQL = """
INSERT INTO late_events (
    event_id, entity_id, event_time, temperature_c,
    window_start, window_end, watermark_at_arrival, lateness_seconds
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING;
"""

INSERT_DEAD_LETTER_SQL = """
INSERT INTO dead_letter_events (
    message_fingerprint, raw_payload, error_reason,
    kafka_topic, kafka_partition, kafka_offset
)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (message_fingerprint) DO NOTHING;
"""

INSERT_PROCESSED_EVENT_SQL = """
INSERT INTO processed_events (event_id, entity_id, event_time, outcome)
VALUES (%s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING;
"""

UPSERT_WATERMARK_SQL = """
INSERT INTO entity_watermarks (entity_id, max_event_time, updated_at)
VALUES (%s, %s, NOW())
ON CONFLICT (entity_id) DO UPDATE SET
    max_event_time = GREATEST(entity_watermarks.max_event_time, EXCLUDED.max_event_time),
    updated_at     = NOW();
"""


class PostgresRepository:
    """Manages transactional idempotent writes and crash-recovery reads against PostgreSQL."""

    def __init__(self, settings: PostgresSettings) -> None:
        self._settings = settings
        self._conn: psycopg.Connection | None = None

    def connect_with_retry(self, max_wait_seconds: float = 60.0) -> None:
        deadline = time.monotonic() + max_wait_seconds
        last_err: Exception | None = None
        while time.monotonic() < deadline:
            try:
                self._conn = psycopg.connect(self._settings.conninfo, autocommit=False)
                logger.info(
                    "Connected to PostgreSQL at %s:%d/%s.",
                    self._settings.host,
                    self._settings.port,
                    self._settings.dbname,
                )
                return
            except Exception as exc:  # pragma: no cover - container startup retry
                last_err = exc
                logger.warning("Waiting for PostgreSQL (%s)...", exc)
                time.sleep(2.0)
        raise RuntimeError(f"PostgreSQL connection timed out: {last_err}")

    @property
    def conn(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self.connect_with_retry()
        assert self._conn is not None
        return self._conn

    def apply_migrations(self, migration_path: str | Path = "sql/001_init.sql") -> None:
        sql_text = Path(migration_path).read_text(encoding="utf-8")
        with self.conn.cursor() as cur:
            cur.execute(sql_text)
        self.conn.commit()

    def load_recovery_state(self) -> RecoveryState:
        """Load committed aggregates, entity watermarks, and seen event IDs from PostgreSQL."""
        aggregates: list[WindowAggregate] = []
        watermarks: dict[str, datetime] = {}
        seen_ids: set[str] = set()

        with self.conn.cursor() as cur:
            cur.execute(
                """
                SELECT window_start, window_end, entity_id, event_count, sum_value, avg_value
                FROM window_aggregates
                """
            )
            for row in cur.fetchall():
                aggregates.append(
                    WindowAggregate(
                        window_start=row[0],
                        window_end=row[1],
                        entity_id=row[2],
                        event_count=int(row[3]),
                        sum_value=float(row[4]),
                        avg_value=float(row[5]),
                    )
                )

            cur.execute("SELECT entity_id, max_event_time FROM entity_watermarks")
            for entity_id, max_ts in cur.fetchall():
                watermarks[str(entity_id)] = max_ts

            cur.execute("SELECT event_id FROM processed_events")
            for (event_id,) in cur.fetchall():
                seen_ids.add(str(event_id))

        self.conn.commit()
        logger.info(
            "Hydrated state from PostgreSQL: %d windows, %d entity watermarks, %d seen events.",
            len(aggregates),
            len(watermarks),
            len(seen_ids),
        )
        return RecoveryState(
            aggregates=aggregates,
            watermarks=watermarks,
            seen_event_ids=seen_ids,
        )

    def commit_batch(self, batch: SinkBatch) -> None:
        """Atomically persist all changes in `batch` in a single PostgreSQL transaction."""
        if batch.is_empty:
            return

        try:
            with self.conn.cursor() as cur:
                if batch.window_upserts:
                    cur.executemany(
                        UPSERT_WINDOW_SQL,
                        [
                            (
                                agg.window_start,
                                agg.window_end,
                                agg.entity_id,
                                agg.event_count,
                                agg.sum_value,
                                agg.avg_value,
                            )
                            for agg in batch.window_upserts.values()
                        ],
                    )

                if batch.late_events:
                    cur.executemany(
                        INSERT_LATE_EVENT_SQL,
                        [
                            (
                                rec.event_id,
                                rec.entity_id,
                                rec.event_time,
                                rec.temperature_c,
                                rec.window_start,
                                rec.window_end,
                                rec.watermark_at_arrival,
                                rec.lateness_seconds,
                            )
                            for rec in batch.late_events
                        ],
                    )

                if batch.dead_letters:
                    cur.executemany(
                        INSERT_DEAD_LETTER_SQL,
                        [
                            (
                                dl.message_fingerprint,
                                dl.raw_payload,
                                dl.error_reason,
                                dl.kafka_topic,
                                dl.kafka_partition,
                                dl.kafka_offset,
                            )
                            for dl in batch.dead_letters
                        ],
                    )

                if batch.processed_events:
                    cur.executemany(
                        INSERT_PROCESSED_EVENT_SQL,
                        [
                            (ev.event_id, ev.entity_id, ev.event_time, outcome)
                            for ev, outcome in batch.processed_events
                        ],
                    )

                if batch.watermarks:
                    cur.executemany(
                        UPSERT_WATERMARK_SQL,
                        list(batch.watermarks.items()),
                    )

            self.conn.commit()
        except Exception:
            if self._conn is not None and not self._conn.closed:
                self._conn.rollback()
            raise

    def close(self) -> None:
        if self._conn is not None and not self._conn.closed:
            self._conn.close()
