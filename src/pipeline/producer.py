"""Kafka replay producer with configurable replay speed, topic provisioning, and fault injection."""

from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from pipeline.config import KafkaSettings, PipelineSettings
from pipeline.fault_injection import (
    build_faulty_stream,
    extract_message_key,
    read_replay_stream,
    write_replay_stream,
)
from pipeline.source import (
    fetch_open_meteo_baselines,
    generate_source_events,
    load_events_jsonl,
    write_events_jsonl,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("pipeline.producer")


def ensure_topic_exists(
    bootstrap_servers: str,
    topic_name: str,
    num_partitions: int,
    max_wait_seconds: float = 60.0,
) -> None:
    """Wait for Kafka broker readiness and ensure the target topic exists with `num_partitions`."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    deadline = time.monotonic() + max_wait_seconds
    last_err: Exception | None = None

    while time.monotonic() < deadline:
        try:
            metadata = admin.list_topics(timeout=5.0)
            if topic_name in metadata.topics:
                actual_partitions = len(metadata.topics[topic_name].partitions)
                logger.info(
                    "Kafka topic '%s' ready (%d partitions).",
                    topic_name,
                    actual_partitions,
                )
                return

            futures = admin.create_topics(
                [NewTopic(topic_name, num_partitions=num_partitions, replication_factor=1)]
            )
            for t_name, future in futures.items():
                try:
                    future.result(timeout=10.0)
                    logger.info(
                        "Created Kafka topic '%s' with %d partitions.",
                        t_name,
                        num_partitions,
                    )
                except KafkaException as exc:
                    # Ignore TOPIC_ALREADY_EXISTS race condition
                    if "TOPIC_ALREADY_EXISTS" not in str(exc):
                        raise
            return
        except Exception as exc:  # pragma: no cover - broker startup retry loop
            last_err = exc
            logger.warning("Waiting for Kafka broker at %s (%s)...", bootstrap_servers, exc)
            time.sleep(2.0)

    raise RuntimeError(
        f"Could not connect to Kafka at {bootstrap_servers} within {max_wait_seconds}s: {last_err}"
    )


def _try_extract_event_time(raw_line: str) -> datetime | None:
    try:
        obj = json.loads(raw_line)
        if isinstance(obj, dict) and isinstance(obj.get("event_time"), str):
            raw_ts = obj["event_time"].strip()
            if raw_ts.endswith("Z"):
                raw_ts = raw_ts[:-1] + "+00:00"
            dt = datetime.fromisoformat(raw_ts)
            return dt.astimezone(timezone.utc) if dt.tzinfo else None
    except (ValueError, json.JSONDecodeError):
        return None
    return None


def prepare_replay_file(
    pipeline_cfg: PipelineSettings,
    *,
    fetch_live: bool = False,
    duration_seconds: int = 1800,
) -> Path:
    """Ensure clean source file exists, inject deterministic faults, and write replay file."""
    source_path = Path(pipeline_cfg.source_events_path)
    if fetch_live or not source_path.exists():
        baselines = None
        if fetch_live:
            logger.info("Polling live Open-Meteo public API for station baselines...")
            baselines = fetch_open_meteo_baselines()
        logger.info("Generating clean source events -> %s", source_path)
        events = generate_source_events(
            duration_seconds=duration_seconds,
            station_baselines=baselines,
        )
        write_events_jsonl(events, source_path)
    else:
        events = load_events_jsonl(source_path)

    lines, stats = build_faulty_stream(
        events,
        seed=pipeline_cfg.fault_seed,
        late_rate=pipeline_cfg.late_event_rate,
        malformed_rate=pipeline_cfg.malformed_event_rate,
        window_size_seconds=pipeline_cfg.window_size_seconds,
        allowed_lateness_seconds=pipeline_cfg.allowed_lateness_seconds,
    )
    replay_path = write_replay_stream(lines, pipeline_cfg.replay_stream_path)
    logger.info(
        "Prepared replay stream at %s (seed=%d): total=%d, clean=%d, "
        "late=%d (%.1f%%: within_allowance=%d, expired=%d), malformed=%d (%.1f%%)",
        replay_path,
        pipeline_cfg.fault_seed,
        stats.total_emitted,
        stats.clean_in_order,
        stats.late_total,
        stats.late_share * 100.0,
        stats.late_within_allowance,
        stats.late_after_allowance,
        stats.malformed_total,
        stats.malformed_share * 100.0,
    )
    return replay_path


def replay_to_kafka(
    kafka_cfg: KafkaSettings,
    replay_path: Path,
    *,
    replay_speed: float,
) -> float:
    """Replay saved stream lines into Kafka keyed by `entity_id` at `replay_speed`x real time.

    `replay_speed = 60.0` replays 1 hour of event-time data in 1 minute of wall-clock time.
    `replay_speed <= 0` disables pacing for maximum-throughput benchmarking.
    """
    ensure_topic_exists(
        kafka_cfg.bootstrap_servers,
        kafka_cfg.topic,
        kafka_cfg.partitions,
    )

    # enable.idempotence=True + max.in.flight.requests.per.connection <= 5 guarantees
    # strict per-partition ordering without broker-side duplicates on transient retries.
    producer = Producer(
        {
            "bootstrap.servers": kafka_cfg.bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5 if replay_speed > 0 else 20,
            "batch.num.messages": 10000,
        }
    )

    lines = read_replay_stream(replay_path)
    delivery_errors: list[str] = []

    def on_delivery(err: object, _msg: object) -> None:
        if err is not None:
            delivery_errors.append(str(err))

    first_event_ts: datetime | None = None
    stream_clock_ts: datetime | None = None
    wall_start = time.monotonic()

    logger.info(
        "Starting Kafka replay of %d events to topic '%s' (%d partitions) at speed=%s...",
        len(lines),
        kafka_cfg.topic,
        kafka_cfg.partitions,
        f"{replay_speed}x" if replay_speed > 0 else "MAX (unlimited)",
    )

    for seq, raw_line in enumerate(lines):
        if replay_speed > 0:
            ev_ts = _try_extract_event_time(raw_line)
            if ev_ts is not None:
                if first_event_ts is None:
                    first_event_ts = ev_ts
                    stream_clock_ts = ev_ts
                elif stream_clock_ts is not None and ev_ts > stream_clock_ts:
                    stream_clock_ts = ev_ts
                    target_wall_elapsed = (
                        stream_clock_ts - first_event_ts
                    ).total_seconds() / replay_speed
                    sleep_needed = (wall_start + target_wall_elapsed) - time.monotonic()
                    if sleep_needed > 0.002:
                        time.sleep(sleep_needed)

        msg_key = extract_message_key(raw_line)
        payload_bytes = raw_line.encode("utf-8")

        while True:
            try:
                producer.produce(
                    topic=kafka_cfg.topic,
                    key=msg_key.encode("utf-8"),
                    value=payload_bytes,
                    headers=[("stream_seq", str(seq).encode("utf-8"))],
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                producer.poll(0.05)

        if seq % 500 == 0:
            producer.poll(0)

    remaining = producer.flush(timeout=30.0)
    elapsed = time.monotonic() - wall_start

    if remaining > 0 or delivery_errors:
        raise RuntimeError(
            f"Producer failed to deliver all messages: remaining={remaining}, "
            f"errors={delivery_errors[:3]}"
        )

    rate = len(lines) / elapsed if elapsed > 0 else float("inf")
    logger.info(
        "Completed Kafka replay: %d messages published in %.2fs (%.1f events/sec).",
        len(lines),
        elapsed,
        rate,
    )
    return elapsed


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Prepare deterministic faulty telemetry stream and replay it to Kafka."
    )
    parser.add_argument(
        "--prepare-only",
        action="store_true",
        help="Generate source & fault-injected replay file on disk without connecting to Kafka",
    )
    parser.add_argument(
        "--replay-existing",
        action="store_true",
        help="Replay existing REPLAY_STREAM_PATH verbatim without regenerating faults",
    )
    parser.add_argument(
        "--fetch-live",
        action="store_true",
        help="Poll live Open-Meteo API before generating source events",
    )
    parser.add_argument(
        "--speed",
        type=float,
        default=None,
        help="Override REPLAY_SPEED (e.g., 60 = 1h/min, 0 = max throughput)",
    )
    parser.add_argument(
        "--duration-seconds",
        type=int,
        default=1800,
        help="Event-time duration when generating source file (default: 1800)",
    )
    args = parser.parse_args()

    kafka_cfg = KafkaSettings.from_env()
    pipeline_cfg = PipelineSettings.from_env()
    speed = pipeline_cfg.replay_speed if args.speed is None else args.speed

    replay_path = Path(pipeline_cfg.replay_stream_path)
    if not args.replay_existing or not replay_path.exists():
        replay_path = prepare_replay_file(
            pipeline_cfg,
            fetch_live=args.fetch_live,
            duration_seconds=args.duration_seconds,
        )

    if args.prepare_only:
        return

    replay_to_kafka(kafka_cfg, replay_path, replay_speed=speed)


if __name__ == "__main__":
    main()
