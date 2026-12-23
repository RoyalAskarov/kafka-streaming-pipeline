# Event-Time Streaming Telemetry Pipeline (Python, Apache Kafka, PostgreSQL)

**Author:** Royal Askarov  
**Student ID:** `M2026200724`  
**Derived Window Parameters (`2026200724 mod 3 = 1`):**
- **Tumbling Window Size:** `60 seconds`
- **Allowed Lateness:** `30 seconds`

---

## Overview

This project implements a containerized, fault-tolerant event-time streaming data pipeline using **Python 3.12**, **Apache Kafka 3.8 (KRaft mode)**, and **PostgreSQL 16**:

1. **Event Source & Replay Producer (`src/pipeline/source.py`, `src/pipeline/producer.py`)** — Captures IoT environmental weather-station telemetry across 10 Eurasian/European stations (with optional live polling from the keyless public **Open-Meteo Weather API**), saves events to disk, deterministically injects seeded late/out-of-order and malformed events (`src/pipeline/fault_injection.py`), and replays them into a **4-partition** Kafka topic keyed by `entity_id` at a configurable speed (default `60x` = 1 hour of data per minute).
2. **Validation & Custom Tumbling Window Consumer (`src/pipeline/validation.py`, `src/pipeline/windowing.py`, `src/pipeline/consumer.py`)** — Validates every incoming message (routing malformed events and bursts to `dead_letter_events` with failure reasons), aggregates valid events into custom pure-Python **60-second tumbling windows** per entity (`event_count` and `avg_value` of `temperature_c`) using per-entity event-time watermarks (`T_max - 30s`), routes expired-window arrivals to `late_events`, and writes idempotently to PostgreSQL before synchronously committing Kafka offsets.
3. **Independent Pandas Verification & Benchmarking (`src/pipeline/verify.py`, `src/pipeline/benchmark.py`)** — Recomputes ground-truth window aggregates, late-event counts, and dead-letter counts directly from the replay file using vectorized **Pandas** (without importing the pipeline's windowing or validation logic) and verifies 100% agreement against PostgreSQL.

See [**`DESIGN.md`**](DESIGN.md) for detailed architectural answers with exact file and line references.

```mermaid
flowchart LR
    API["Open-Meteo Public API /<br/>Telemetry Generator"] --> SRC["data/source_events.jsonl<br/>(3,000 clean events)"]
    SRC --> FI["Seeded Fault Injector<br/>(seed=42: 8% late, 2% malformed)"]
    FI --> REP["data/replay_stream.jsonl"]
    REP --> PROD["Kafka Producer<br/>(key = entity_id, configurable speed)"]
    PROD --> KAFKA[("Apache Kafka<br/>topic: iot-sensor-events<br/>4 partitions")]
    KAFKA --> CONS["Python Consumer<br/>(manual post-write offset commit)"]
    CONS -->|Invalid / Malformed| DLQ[("PostgreSQL:<br/>dead_letter_events")]
    CONS -->|Window open: W_end > watermark| AGG[("PostgreSQL:<br/>window_aggregates<br/>(UPSERT by window_start, entity_id)")]
    CONS -->|Window closed: W_end <= watermark| LATE[("PostgreSQL:<br/>late_events")]
    REP -.->|Independent Ground Truth| VER["Pandas Verifier<br/>(pipeline.verify)"]
    AGG -.-> VER
    LATE -.-> VER
    DLQ -.-> VER
```

---

## How to Run

### 1. Start the Full Pipeline (Single Command)

The entire stack (KRaft Kafka, PostgreSQL with named volume `postgres_data`, consumer, and replay producer, all with container healthchecks) starts with a single command:

```bash
docker compose up --build
```

*(Optional)* To customize credentials, replay speed, or fault rates locally without modifying tracked files, copy `.env.example` to `.env` (which is gitignored so secrets are never committed):

```bash
cp .env.example .env
docker compose up -d --build
```

At the default `REPLAY_SPEED=60.0` (1 hour of event-time data per 1 minute of wall-clock time), the 30-minute canonical stream (`3,000` events) completes streaming in ~30 seconds.

### 2. Run Independent Pandas Verification

Once the producer finishes replaying, verify that PostgreSQL matches the independent Pandas recomputation across every `(window_start, entity_id)` bucket, `late_events`, and `dead_letter_events`:

```bash
docker compose exec consumer python -m pipeline.verify
```

Expected output:

```text
========================================================================
PANDAS vs POSTGRESQL INDEPENDENT VERIFICATION REPORT
========================================================================
Replay file             : data/replay_stream.jsonl (3000 raw messages)
Window parameters       : window=60s, allowed_lateness=30s
------------------------------------------------------------------------
Metric                             | Pandas Expected | PostgreSQL Actual
------------------------------------------------------------------------
Distinct (window, entity) rows     |             300 |               300
Aggregated in-window events        |            2811 |              2811
Expired-window late_events         |             129 |               129
Malformed dead_letter_events       |              60 |                60
------------------------------------------------------------------------
VERIFICATION PASSED: 100% exact match across all 300 windows (max |avg_diff| = 1.78e-15).
========================================================================
```

### 3. Test Crash Recovery (`SIGKILL`) and Replay Idempotency

Kill the consumer mid-stream with `SIGKILL` (simulating an abrupt crash between a PostgreSQL commit and a Kafka offset commit), restart it, or replay the entire stream a second time:

```bash
# Start at 120x speed in background
REPLAY_SPEED=120 docker compose up -d --build

# Kill consumer abruptly mid-stream and restart it
sleep 6
docker kill -s KILL pipeline-consumer
docker compose up -d consumer

# Wait for producer and verify identical results
docker wait pipeline-producer
docker compose exec consumer python -m pipeline.verify

# Replay all 3,000 events a second time and verify tables remain unchanged
docker compose run --rm producer python -m pipeline.producer --replay-existing --speed 0
docker compose exec consumer python -m pipeline.verify
```

### 4. Poll Live Open-Meteo API or Custom Fault Seeds

```bash
# Poll live station temperatures from the public Open-Meteo API and regenerate replay file
docker compose run --rm producer python -m pipeline.producer --fetch-live --prepare-only

# Replay with a custom seed and speed (e.g. 180x real-time)
FAULT_SEED=99 REPLAY_SPEED=180 docker compose up --build producer
```

### 5. Run Unit Tests (No Running Broker or Database Required)

All validation, tumbling windowing, watermark/lateness, fault-injection, and crash-recovery processor logic is strictly separated from `confluent_kafka` and `psycopg`:

```bash
pip install -r requirements.txt
pytest -v
```

---

## Event Source & Fault Injection

### Source Description & Fields

Events represent ambient weather telemetry readings from 10 distributed monitoring stations (`station-baku`, `station-berlin`, `station-vienna`, `station-zurich`, `station-stockholm`, `station-warsaw`, `station-prague`, `station-madrid`, `station-rome`, `station-oslo`), sampled every 6 seconds over 30 minutes (`3,000` events across `300` entity-windows). Baseline station temperatures can be polled live from the public **Open-Meteo API** (`https://api.open-meteo.com/v1/forecast`, no API key required) via `--fetch-live` and are saved to `data/source_events.jsonl` for reproducible replay.

| Field | Type | Example | Description |
| :--- | :--- | :--- | :--- |
| `event_id` | `string` (UUIDv5) | `"6e0f1d38-5d1a-5e14-9a43-19d74f82e0a1"` | Globally unique deterministic event identifier |
| `event_time` | `string` (ISO-8601 UTC) | `"2026-12-20T12:04:18.500Z"` | Event creation timestamp in UTC |
| `entity_id` | `string` | `"station-baku"` | Monitoring station identifier (used as Kafka message key) |
| `temperature_c` | `float` | `11.84` | Numeric temperature reading in degrees Celsius |

### Partition Count & Message Key

- **Topic:** `iot-sensor-events` with **`4` partitions** (`KAFKA_PARTITIONS=4`).
- **Message Key:** `entity_id` (UTF-8 bytes), published with `enable.idempotence=True` and `acks="all"`.
- **Ordering Guarantee:** Kafka hashes `entity_id` deterministically to a single partition, ensuring all events for the same station remain in strict emission order while allowing up to 4 parallel consumer instances in a consumer group.

### Deterministic Fault Injection (`src/pipeline/fault_injection.py`)

Controlled via an isolated `random.Random(FAULT_SEED)` generator (`FAULT_SEED=42` by default) so identical seeds always produce the exact same byte-for-byte stream (`data/replay_stream.jsonl`):
- **Late & Out-of-Order Events (`LATE_EVENT_RATE=0.08`, 8.0% ≥ 5% required):** `240` events are held back per entity and released after subsequent events advance event time — `111` arrive out-of-order **within** the 30-second allowed lateness (updating open windows) and `129` arrive **after** the 30-second lateness allowance has expired (routed to `late_events`).
- **Malformed Events (`MALFORMED_EVENT_RATE=0.02`, 2.0% ≥ 1% required):** `60` messages are corrupted across 6 failure modes (truncated JSON, missing `temperature_c`, missing `entity_id`, invalid ISO date, string `"SENSOR_FAULT_NAN"` in numeric field, and `+250..999°C` sensor spikes), including a **contiguous mid-stream burst of 8 malformed messages** to verify consumer resilience.

---

## Validation Rules (`src/pipeline/validation.py`)

Every message is validated before reaching the windowing engine. Invalid messages are **never silently dropped**; each is assigned a deterministic SHA-256 `message_fingerprint` and persisted to `dead_letter_events` with its exact failure reason:

| Error Reason Prefix | Validation Rule |
| :--- | :--- |
| `EMPTY_PAYLOAD` | Message payload is `None`, empty, or whitespace-only |
| `DECODE_ERROR` | Raw bytes are not valid UTF-8 |
| `MALFORMED_JSON` | Payload fails `json.loads` syntax parsing |
| `NON_OBJECT_JSON` | Parsed JSON root is not a JSON object (`dict`) |
| `MISSING_FIELD` | Any of `event_id`, `event_time`, `entity_id`, `temperature_c` is absent or `null` |
| `INVALID_EVENT_ID` / `INVALID_ENTITY_ID` | Identifier is not a non-empty string |
| `INVALID_TIMESTAMP` | `event_time` is not a valid timezone-aware ISO-8601 timestamp |
| `INVALID_NUMERIC_FIELD` / `NON_FINITE_VALUE` | `temperature_c` is boolean, non-numeric, `NaN`, or `±Infinity` |
| `OUT_OF_RANGE_VALUE` | `temperature_c` lies outside physically valid station bounds `[-60.0, 85.0]` °C |

---

## Windowing, Watermarks & Delivery Approach

### Window & Allowed-Lateness Parameters (`Student ID mod 3`)

For student ID **`M2026200724`**, extracting the numeric ID gives `2026200724 mod 3 = 1`:
- **Tumbling Window Size ($W$):** `60 seconds` — each event at UTC epoch timestamp $t$ maps to $[W_{\text{start}}, W_{\text{end}})$ where $W_{\text{start}} = \lfloor t / 60 \rfloor \times 60$ and $W_{\text{end}} = W_{\text{start}} + 60$.
- **Allowed Lateness ($L$):** `30 seconds` — implemented from scratch in `src/pipeline/windowing.py` without Flink, Spark, or external stream libraries.
- **Watermark & Closure Rule:** For each entity $e$, the consumer tracks $T_{\max}(e)$, the maximum valid `event_time` seen for $e$, defining $\text{watermark}(e) = T_{\max}(e) - 30\text{ s}$. A window $[W_{\text{start}}, W_{\text{end}})$ is **open** while $W_{\text{end}} > \text{watermark}(e)$ (updating `window_aggregates`) and **closed** once $W_{\text{end}} \le \text{watermark}(e)$ (routing late arrivals to `late_events`).

### PostgreSQL Table Definitions (`sql/001_init.sql`)

| Table | Primary Key | Purpose & Key Columns |
| :--- | :--- | :--- |
| `window_aggregates` | `(window_start, entity_id)` | Tumbling window results: `window_start`, `window_end`, `entity_id`, `event_count`, `sum_value`, `avg_value`, `updated_at` |
| `late_events` | `event_id` | Valid events arriving after window closure: `entity_id`, `event_time`, `temperature_c`, `window_start`, `window_end`, `watermark_at_arrival`, `lateness_seconds` |
| `dead_letter_events` | `message_fingerprint` | Rejected payloads: `raw_payload`, `error_reason`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `failed_at` |
| `processed_events` | `event_id` | Deduplication ledger (`entity_id`, `event_time`, `outcome`) preventing double-counting across crashes or full replays |
| `entity_watermarks` | `entity_id` | Persisted `max_event_time` per entity so window closure state survives consumer restarts |

### Safe Sink & Delivery Approach

- **At-Least-Once Kafka Consumption + Idempotent Transactional PostgreSQL Sink (Effectively-Once State Materialization):**
  - `enable.auto.commit` is set to `False`.
  - Each micro-batch updates `window_aggregates` (`ON CONFLICT (window_start, entity_id) DO UPDATE`), `late_events` (`ON CONFLICT (event_id) DO NOTHING`), `dead_letter_events` (`ON CONFLICT (message_fingerprint) DO NOTHING`), `processed_events`, and `entity_watermarks` inside **one atomic PostgreSQL transaction** (`conn.commit()`).
  - `consumer.commit(asynchronous=False)` commits the Kafka offset **only after** `conn.commit()` succeeds.
  - On startup or partition reassignment, `StreamProcessor.rehydrate_from_sink()` reloads committed `window_aggregates`, `entity_watermarks`, and `processed_events` from PostgreSQL, protecting against both lost updates (crash before DB commit) and duplicate accumulation (crash after DB commit before Kafka offset commit, or full stream replay).

---

## Throughput Measurements & Bottleneck Analysis

Measured using `python -m pipeline.benchmark --num-events 15000` (`15,000` faulty events across 4 partitions, 8% late, 2% malformed) inside the Docker Compose stack (`apache/kafka:3.8.1`, `postgres:16-alpine`, `python:3.12-slim` on a standard Linux x86_64 runner):

| Benchmark Stage / Mode | Producer Publish Rate | Consumer + PG Commit Rate | Full End-to-End Throughput |
| :--- | ---: | ---: | ---: |
| **Pure-Python CPU (Validation + Windowing in RAM)** | — | — | **106,888 events/sec** |
| **Full Pipeline (`CONSUMER_BATCH_SIZE=1`)** | 194,745 events/sec | 1,187 events/sec | **1,174 events/sec** |
| **Full Pipeline (`CONSUMER_BATCH_SIZE=100`, default)** | 211,536 events/sec | 17,164 events/sec | **14,878 events/sec** |
| **Full Pipeline (`CONSUMER_BATCH_SIZE=500`)** | 197,329 events/sec | 20,540 events/sec | **17,282 events/sec** |

### What Limits Throughput?

1. **Not CPU or Kafka Ingestion:** Pure-Python validation and tumbling window aggregation processes **106,888 events/sec** on a single core, and `librdkafka` (`confluent-kafka`) publishes to the 4-partition broker at **~200,000 events/sec**.
2. **Synchronous Dual-Commit Durability Barriers (`batch_size=1` → 1,174 events/sec):** Committing every single message individually requires a synchronous PostgreSQL WAL `fsync` (`conn.commit()`) followed by a synchronous Kafka offset commit round-trip (`consumer.commit(asynchronous=False)`), costing ~0.84 ms of synchronous I/O latency per event.
3. **Micro-Batch Amortization (`batch_size=100` → 14,878 events/sec; `batch_size=500` → 17,282 events/sec):** Grouping 100–500 messages into a single PostgreSQL transaction + single synchronous offset commit amortizes WAL flush and broker RPC latency by **12.7×–17.3×**, shifting the remaining ceiling to PostgreSQL B-tree primary-key index lookups/updates across `window_aggregates` and `processed_events` and per-row parameter binding in `executemany`.
