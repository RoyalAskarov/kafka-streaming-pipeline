-- PostgreSQL schema migration for the event-time streaming telemetry pipeline.
-- Safe to execute repeatedly (idempotent DDL).

CREATE TABLE IF NOT EXISTS window_aggregates (
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    entity_id    TEXT        NOT NULL,
    event_count  BIGINT      NOT NULL CHECK (event_count >= 0),
    sum_value    DOUBLE PRECISION NOT NULL,
    avg_value    DOUBLE PRECISION NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, entity_id)
);

CREATE INDEX IF NOT EXISTS idx_window_aggregates_entity
    ON window_aggregates (entity_id, window_start);

CREATE TABLE IF NOT EXISTS late_events (
    event_id             TEXT             PRIMARY KEY,
    entity_id            TEXT             NOT NULL,
    event_time           TIMESTAMPTZ      NOT NULL,
    temperature_c        DOUBLE PRECISION NOT NULL,
    window_start         TIMESTAMPTZ      NOT NULL,
    window_end           TIMESTAMPTZ      NOT NULL,
    watermark_at_arrival TIMESTAMPTZ      NOT NULL,
    lateness_seconds     DOUBLE PRECISION NOT NULL,
    recorded_at          TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_late_events_entity_window
    ON late_events (entity_id, window_start);

CREATE TABLE IF NOT EXISTS dead_letter_events (
    message_fingerprint TEXT        PRIMARY KEY,
    raw_payload         TEXT        NOT NULL,
    error_reason        TEXT        NOT NULL,
    kafka_topic         TEXT,
    kafka_partition     INTEGER,
    kafka_offset        BIGINT,
    failed_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Crash-recovery & replay-idempotency state tables:
-- Guarantee that killing/restarting the consumer before a Kafka offset commit
-- or replaying the entire event stream twice never double-counts aggregates.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id     TEXT        PRIMARY KEY,
    entity_id    TEXT        NOT NULL,
    event_time   TIMESTAMPTZ NOT NULL,
    outcome      TEXT        NOT NULL CHECK (outcome IN ('AGGREGATED', 'LATE')),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS entity_watermarks (
    entity_id      TEXT        PRIMARY KEY,
    max_event_time TIMESTAMPTZ NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
