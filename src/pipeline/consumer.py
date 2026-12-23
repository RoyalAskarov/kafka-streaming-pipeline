"""Kafka consumer runtime loop with post-write synchronous offset commits."""

from __future__ import annotations

import logging
import os
import signal
import time
from pathlib import Path

from confluent_kafka import Consumer

from pipeline.config import KafkaSettings, PipelineSettings, PostgresSettings
from pipeline.processor import IncomingKafkaMessage, StreamProcessor
from pipeline.producer import ensure_topic_exists
from pipeline.repository import PostgresRepository

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("pipeline.consumer")

HEARTBEAT_FILE = Path(os.environ.get("CONSUMER_HEARTBEAT_FILE", "/tmp/consumer_healthy"))


def _touch_heartbeat() -> None:
    try:
        HEARTBEAT_FILE.parent.mkdir(parents=True, exist_ok=True)
        HEARTBEAT_FILE.write_text(str(time.time()), encoding="utf-8")
    except OSError:
        pass


def _extract_stream_seq(headers: list[tuple[str, bytes | None]] | None) -> str | None:
    if not headers:
        return None
    for key, val in headers:
        if key == "stream_seq" and val is not None:
            return val.decode("utf-8", errors="replace")
    return None


def run_consumer_loop() -> None:
    kafka_cfg = KafkaSettings.from_env()
    pg_cfg = PostgresSettings.from_env()
    pipeline_cfg = PipelineSettings.from_env()
    batch_size = int(os.environ.get("CONSUMER_BATCH_SIZE", "100"))

    ensure_topic_exists(
        kafka_cfg.bootstrap_servers,
        kafka_cfg.topic,
        kafka_cfg.partitions,
    )

    repo = PostgresRepository(pg_cfg)
    repo.connect_with_retry()
    repo.apply_migrations("sql/001_init.sql")

    processor = StreamProcessor(
        window_size_seconds=pipeline_cfg.window_size_seconds,
        allowed_lateness_seconds=pipeline_cfg.allowed_lateness_seconds,
        sink=repo,
    )

    consumer = Consumer(
        {
            "bootstrap.servers": kafka_cfg.bootstrap_servers,
            "group.id": kafka_cfg.consumer_group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )

    running = True

    def handle_shutdown(signum: int, _frame: object) -> None:
        nonlocal running
        logger.info("Received signal %d; shutting down consumer cleanly...", signum)
        running = False

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    def on_assign(_consumer: Consumer, partitions: list[object]) -> None:
        logger.info("Assigned partitions: %s — hydrating state from PostgreSQL.", partitions)
        processor.rehydrate_from_sink()

    consumer.subscribe([kafka_cfg.topic], on_assign=on_assign)
    _touch_heartbeat()
    logger.info(
        "Consumer started on topic '%s' (group='%s', window=%ds, allowed_lateness=%ds).",
        kafka_cfg.topic,
        kafka_cfg.consumer_group,
        pipeline_cfg.window_size_seconds,
        pipeline_cfg.allowed_lateness_seconds,
    )

    last_log_time = time.monotonic()
    try:
        while running:
            _touch_heartbeat()
            raw_msgs = consumer.consume(num_messages=batch_size, timeout=0.5)
            if not raw_msgs:
                continue

            valid_kafka_msgs: list[IncomingKafkaMessage] = []
            for m in raw_msgs:
                if m is None:
                    continue
                if m.error():
                    logger.error("Kafka consumer error: %s", m.error())
                    continue
                valid_kafka_msgs.append(
                    IncomingKafkaMessage(
                        raw_value=m.value(),
                        topic=m.topic(),
                        partition=m.partition(),
                        offset=m.offset(),
                        stream_seq=_extract_stream_seq(m.headers()),
                    )
                )

            if not valid_kafka_msgs:
                continue

            # Step 1: Write and commit window upserts / late events / dead letters to PostgreSQL
            processor.process_and_persist_messages(valid_kafka_msgs)

            # Step 2: Commit Kafka offsets ONLY AFTER PostgreSQL transaction commit succeeded!
            consumer.commit(asynchronous=False)

            now = time.monotonic()
            if now - last_log_time >= 3.0:
                logger.info(
                    "Progress: aggregated=%d, late=%d, dead_letters=%d, duplicates_skipped=%d",
                    processor.total_aggregated,
                    processor.total_late,
                    processor.total_dead_letters,
                    processor.total_duplicates,
                )
                last_log_time = now
    finally:
        logger.info(
            "Closing consumer (final totals: aggregated=%d, late=%d, dead_letters=%d, duplicates=%d).",
            processor.total_aggregated,
            processor.total_late,
            processor.total_dead_letters,
            processor.total_duplicates,
        )
        consumer.close()
        repo.close()


if __name__ == "__main__":
    run_consumer_loop()
