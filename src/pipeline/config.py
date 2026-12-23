"""Centralized environment-driven configuration and student ID parameter derivation."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass

DEFAULT_STUDENT_NAME = "Royal Askarov"
DEFAULT_STUDENT_ID = "M2026200724"

# Parameter mapping table defined by assignment specification:
# remainder 0 -> (30s window, 10s allowed lateness)
# remainder 1 -> (60s window, 30s allowed lateness)
# remainder 2 -> (120s window, 60s allowed lateness)
STUDENT_MOD_PARAMETERS: dict[int, tuple[int, int]] = {
    0: (30, 10),
    1: (60, 30),
    2: (120, 60),
}


def derive_window_parameters(student_id: str) -> tuple[int, int]:
    """Derive (window_size_seconds, allowed_lateness_seconds) from numeric student ID mod 3."""
    digits = "".join(re.findall(r"\d+", student_id))
    if not digits:
        raise ValueError(f"Student ID {student_id!r} must contain numeric digits.")
    remainder = int(digits) % 3
    return STUDENT_MOD_PARAMETERS[remainder]


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str
    topic: str
    partitions: int
    consumer_group: str

    @classmethod
    def from_env(cls) -> KafkaSettings:
        return cls(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic=os.environ.get("KAFKA_TOPIC", "iot-sensor-events"),
            partitions=int(os.environ.get("KAFKA_PARTITIONS", "4")),
            consumer_group=os.environ.get("KAFKA_CONSUMER_GROUP", "iot-window-aggregator"),
        )


@dataclass(frozen=True)
class PostgresSettings:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> PostgresSettings:
        user = os.environ.get("POSTGRES_USER", "")
        password = os.environ.get("POSTGRES_PASSWORD", "")
        if not user or not password:
            raise RuntimeError(
                "POSTGRES_USER and POSTGRES_PASSWORD environment variables must be set. "
                "Never hardcode credentials in source code."
            )
        return cls(
            host=os.environ.get("POSTGRES_HOST", "localhost"),
            port=int(os.environ.get("POSTGRES_PORT", "5432")),
            dbname=os.environ.get("POSTGRES_DB", "telemetry_db"),
            user=user,
            password=password,
        )

    @property
    def conninfo(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.dbname} "
            f"user={self.user} password={self.password}"
        )


@dataclass(frozen=True)
class PipelineSettings:
    student_id: str
    window_size_seconds: int
    allowed_lateness_seconds: int
    source_events_path: str
    replay_stream_path: str
    replay_speed: float
    fault_seed: int
    late_event_rate: float
    malformed_event_rate: float

    @classmethod
    def from_env(cls) -> PipelineSettings:
        student_id = os.environ.get("STUDENT_ID", DEFAULT_STUDENT_ID)
        default_window, default_lateness = derive_window_parameters(student_id)
        return cls(
            student_id=student_id,
            window_size_seconds=int(
                os.environ.get("WINDOW_SIZE_SECONDS", str(default_window))
            ),
            allowed_lateness_seconds=int(
                os.environ.get("ALLOWED_LATENESS_SECONDS", str(default_lateness))
            ),
            source_events_path=os.environ.get(
                "SOURCE_EVENTS_PATH", "data/source_events.jsonl"
            ),
            replay_stream_path=os.environ.get(
                "REPLAY_STREAM_PATH", "data/replay_stream.jsonl"
            ),
            replay_speed=float(os.environ.get("REPLAY_SPEED", "60.0")),
            fault_seed=int(os.environ.get("FAULT_SEED", "42")),
            late_event_rate=float(os.environ.get("LATE_EVENT_RATE", "0.08")),
            malformed_event_rate=float(os.environ.get("MALFORMED_EVENT_RATE", "0.02")),
        )
