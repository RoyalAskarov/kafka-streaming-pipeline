"""Throughput measurement script for pure-Python processing and full Kafka -> PostgreSQL flow."""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

import psycopg
from confluent_kafka import Consumer

from pipeline.config import KafkaSettings, PipelineSettings, PostgresSettings
from pipeline.fault_injection import build_faulty_stream, write_replay_stream
from pipeline.processor import IncomingKafkaMessage, StreamProcessor
from pipeline.producer import ensure_topic_exists, replay_to_kafka
from pipeline.repository import PostgresRepository
from pipeline.source import generate_source_events
from pipeline.validation import validate_raw_message
from pipeline.windowing import TumblingWindowEngine


def benchmark_in_memory_cpu(lines: list[str], window_sec: int, lateness_sec: int) -> float:
    """Measure pure-Python JSON validation + tumbling window + watermark speed (events/sec)."""
    engine = TumblingWindowEngine(
        window_size_seconds=window_sec,
        allowed_lateness_seconds=lateness_sec,
    )
    t0 = time.perf_counter()
    for seq, line in enumerate(lines):
        res = validate_raw_message(line, stream_seq=seq)
        if res.is_valid and res.event is not None:
            engine.process_event(res.event)
    elapsed = time.perf_counter() - t0
    return len(lines) / elapsed


def _reset_db_tables(pg_cfg: PostgresSettings) -> None:
    with psycopg.connect(pg_cfg.conninfo) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    window_aggregates,
                    late_events,
                    dead_letter_events,
                    processed_events,
                    entity_watermarks;
                """
            )
        conn.commit()


def benchmark_end_to_end_pipeline(
    replay_path: Path,
    total_events: int,
    *,
    batch_size: int,
    window_sec: int,
    lateness_sec: int,
) -> tuple[float, float, float]:
    """Measure producer rate, consumer+DB rate, and full end-to-end rate on a fresh topic."""
    base_kafka = KafkaSettings.from_env()
    pg_cfg = PostgresSettings.from_env()

    bench_topic = f"iot-bench-b{batch_size}-{int(time.time())}"
    bench_group = f"iot-bench-group-b{batch_size}-{int(time.time())}"
    kafka_cfg = KafkaSettings(
        bootstrap_servers=base_kafka.bootstrap_servers,
        topic=bench_topic,
        partitions=base_kafka.partitions,
        consumer_group=bench_group,
    )

    ensure_topic_exists(kafka_cfg.bootstrap_servers, kafka_cfg.topic, kafka_cfg.partitions)
    repo = PostgresRepository(pg_cfg)
    repo.connect_with_retry()
    repo.apply_migrations("sql/001_init.sql")
    _reset_db_tables(pg_cfg)

    t_e2e_start = time.perf_counter()
    prod_elapsed = replay_to_kafka(kafka_cfg, replay_path, replay_speed=0.0)
    prod_rate = total_events / prod_elapsed

    processor = StreamProcessor(
        window_size_seconds=window_sec,
        allowed_lateness_seconds=lateness_sec,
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
    consumer.subscribe([kafka_cfg.topic])

    t_cons_start = time.perf_counter()
    consumed = 0
    try:
        while consumed < total_events:
            raw_msgs = consumer.consume(num_messages=batch_size, timeout=1.0)
            if not raw_msgs:
                continue
            batch_msgs: list[IncomingKafkaMessage] = []
            for m in raw_msgs:
                if m is None or m.error():
                    continue
                seq_val = None
                if m.headers():
                    for k, v in m.headers():
                        if k == "stream_seq" and v is not None:
                            seq_val = v.decode("utf-8", errors="replace")
                            break
                batch_msgs.append(
                    IncomingKafkaMessage(
                        raw_value=m.value(),
                        topic=m.topic(),
                        partition=m.partition(),
                        offset=m.offset(),
                        stream_seq=seq_val,
                    )
                )
            if not batch_msgs:
                continue
            processor.process_and_persist_messages(batch_msgs)
            consumer.commit(asynchronous=False)
            consumed += len(batch_msgs)
    finally:
        consumer.close()
        repo.close()

    cons_elapsed = time.perf_counter() - t_cons_start
    e2e_elapsed = time.perf_counter() - t_e2e_start
    return prod_rate, total_events / cons_elapsed, total_events / e2e_elapsed


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure streaming pipeline throughput.")
    parser.add_argument(
        "--num-events",
        type=int,
        default=15000,
        help="Number of events to generate for benchmark (default: 15000)",
    )
    parser.add_argument(
        "--cpu-only",
        action="store_true",
        help="Benchmark pure-Python validation + windowing CPU speed only",
    )
    args = parser.parse_args()

    pipeline_cfg = PipelineSettings.from_env()
    # 10 stations => duration = (num_events / 10) * 6s
    duration_sec = max(600, (args.num_events // 10) * 6)
    clean = generate_source_events(duration_seconds=duration_sec, step_seconds=6, seed=777)
    lines, _ = build_faulty_stream(
        clean,
        seed=42,
        late_rate=pipeline_cfg.late_event_rate,
        malformed_rate=pipeline_cfg.malformed_event_rate,
        window_size_seconds=pipeline_cfg.window_size_seconds,
        allowed_lateness_seconds=pipeline_cfg.allowed_lateness_seconds,
    )

    cpu_rate = benchmark_in_memory_cpu(
        lines,
        pipeline_cfg.window_size_seconds,
        pipeline_cfg.allowed_lateness_seconds,
    )
    print(f"Pure-Python CPU validation + windowing : {cpu_rate:,.0f} events/sec")

    if args.cpu_only:
        return

    bench_path = Path("data/benchmark_stream.jsonl")
    write_replay_stream(lines, bench_path)
    try:
        for b_size in (1, 100, 500):
            prod_r, cons_r, e2e_r = benchmark_end_to_end_pipeline(
                bench_path,
                len(lines),
                batch_size=b_size,
                window_sec=pipeline_cfg.window_size_seconds,
                lateness_sec=pipeline_cfg.allowed_lateness_seconds,
            )
            print(
                f"Batch size={b_size:<4} | Producer: {prod_r:>9,.0f} ev/s | "
                f"Consumer+PG+Commit: {cons_r:>8,.0f} ev/s | End-to-End: {e2e_r:>8,.0f} ev/s"
            )
    finally:
        if bench_path.exists():
            os.remove(bench_path)


if __name__ == "__main__":
    main()
