"""Event source generator and live Open-Meteo public API fetcher.

Produces canonical IoT environmental weather-station telemetry events with:
  - event_id: unique deterministic/UUID identifier (string)
  - event_time: UTC ISO-8601 timestamp (string)
  - entity_id: monitoring station identifier (string, e.g. 'station-baku')
  - temperature_c: ambient temperature reading in degrees Celsius (float)
"""

from __future__ import annotations

import argparse
import json
import math
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests


@dataclass(frozen=True)
class WeatherStation:
    entity_id: str
    city: str
    latitude: float
    longitude: float
    baseline_temp_c: float


STATIONS: tuple[WeatherStation, ...] = (
    WeatherStation("station-baku", "Baku", 40.4093, 49.8671, 11.4),
    WeatherStation("station-berlin", "Berlin", 52.5200, 13.4050, 4.8),
    WeatherStation("station-vienna", "Vienna", 48.2082, 16.3738, 5.6),
    WeatherStation("station-zurich", "Zurich", 47.3769, 8.5417, 3.9),
    WeatherStation("station-stockholm", "Stockholm", 59.3293, 18.0686, -0.8),
    WeatherStation("station-warsaw", "Warsaw", 52.2297, 21.0122, 2.7),
    WeatherStation("station-prague", "Prague", 50.0755, 14.4378, 3.4),
    WeatherStation("station-madrid", "Madrid", 40.4168, -3.7038, 9.8),
    WeatherStation("station-rome", "Rome", 41.9028, 12.4964, 13.2),
    WeatherStation("station-oslo", "Oslo", 59.9139, 10.7522, -2.5),
)

NAMESPACE_TELEMETRY = uuid.UUID("7b8f94f2-4428-4f88-96a8-3f2448601c11")


def fetch_open_meteo_baselines(timeout_seconds: float = 10.0) -> dict[str, float]:
    """Fetch live current temperature_2m baselines from the keyless Open-Meteo public API."""
    lats = ",".join(f"{s.latitude:.4f}" for s in STATIONS)
    lons = ",".join(f"{s.longitude:.4f}" for s in STATIONS)
    url = (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={lats}&longitude={lons}&current=temperature_2m"
    )
    response = requests.get(url, timeout=timeout_seconds)
    response.raise_for_status()
    payload = response.json()

    baselines: dict[str, float] = {}
    records = payload if isinstance(payload, list) else [payload]
    for station, item in zip(STATIONS, records):
        temp = float(item["current"]["temperature_2m"])
        baselines[station.entity_id] = temp
    return baselines


def generate_source_events(
    *,
    duration_seconds: int = 1800,
    step_seconds: int = 6,
    seed: int = 2026,
    start_time: datetime | None = None,
    station_baselines: dict[str, float] | None = None,
) -> list[dict[str, object]]:
    """Generate a clean, timestamp-ordered stream of sensor telemetry events across all stations.

    With default settings (1800s = 30 minutes, 6s interval, 10 stations), generates
    3,000 events (300 per station across thirty 60-second tumbling windows) where events
    for every entity are strictly ordered in event time.
    """
    rng = random.Random(seed)
    base_ts = (
        start_time.astimezone(timezone.utc)
        if start_time is not None
        else datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)
    )

    events: list[dict[str, object]] = []
    num_ticks = duration_seconds // step_seconds

    for tick in range(num_ticks):
        offset_sec = tick * step_seconds
        for idx, station in enumerate(STATIONS):
            # Stagger stations by sub-second / 0.5s offsets within the tick while keeping
            # strict monotonic order per entity
            event_ts = base_ts + timedelta(seconds=offset_sec + (idx % step_seconds) * 0.5)
            base_temp = (
                station_baselines.get(station.entity_id, station.baseline_temp_c)
                if station_baselines
                else station.baseline_temp_c
            )
            # Smooth diurnal wave + small calibrated sensor micro-fluctuation
            wave = 1.2 * math.sin((offset_sec / 600.0) + idx * 0.5)
            noise = rng.gauss(0.0, 0.25)
            reading = round(base_temp + wave + noise, 2)

            deterministic_id = str(
                uuid.uuid5(
                    NAMESPACE_TELEMETRY,
                    f"{seed}:{station.entity_id}:{tick}:{event_ts.isoformat()}",
                )
            )
            events.append(
                {
                    "event_id": deterministic_id,
                    "event_time": event_ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                    "entity_id": station.entity_id,
                    "temperature_c": reading,
                }
            )

    events.sort(key=lambda item: (str(item["event_time"]), str(item["entity_id"])))
    return events


def write_events_jsonl(events: list[dict[str, object]], output_path: str | Path) -> Path:
    """Save clean events to a JSON Lines file (one JSON object per line)."""
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for event in events:
            handle.write(json.dumps(event, separators=(",", ":")) + "\n")
    return path


def load_events_jsonl(input_path: str | Path) -> list[dict[str, object]]:
    """Load clean JSON objects from a JSON Lines file."""
    path = Path(input_path)
    events: list[dict[str, object]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            stripped = line.strip()
            if stripped:
                events.append(json.loads(stripped))
    return events


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate or fetch live Open-Meteo IoT station telemetry events."
    )
    parser.add_argument(
        "--output",
        default="data/source_events.jsonl",
        help="Destination JSONL path (default: data/source_events.jsonl)",
    )
    parser.add_argument(
        "--duration-seconds",
        type=int,
        default=1800,
        help="Simulated event-time span in seconds (default: 1800 = 30 min)",
    )
    parser.add_argument(
        "--step-seconds",
        type=int,
        default=6,
        help="Per-station sampling interval in seconds (default: 6)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=2026,
        help="Random seed for reproducible generation (default: 2026)",
    )
    parser.add_argument(
        "--fetch-live",
        action="store_true",
        help="Poll live Open-Meteo public API for real current station temperatures",
    )
    args = parser.parse_args()

    baselines: dict[str, float] | None = None
    if args.fetch_live:
        baselines = fetch_open_meteo_baselines()

    events = generate_source_events(
        duration_seconds=args.duration_seconds,
        step_seconds=args.step_seconds,
        seed=args.seed,
        station_baselines=baselines,
    )
    path = write_events_jsonl(events, args.output)
    print(f"Saved {len(events)} clean source events to {path}")


if __name__ == "__main__":
    main()
