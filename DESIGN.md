# Design Document

**Author:** Royal Askarov  
**Student ID:** `M2026200724` (`2026200724 mod 3 = 1` → `60s` window size, `30s` allowed lateness)

---

## 1. Why did you choose this partition count and message key, and what ordering does this guarantee?

- **Partition Count (`4`) and Message Key (`entity_id`):**
  - Configured in [`src/pipeline/config.py`](src/pipeline/config.py#L40-L46) (`KAFKA_PARTITIONS=4`) and provisioned via `AdminClient.create_topics` in [`src/pipeline/producer.py`](src/pipeline/producer.py#L34-L72).
  - For every message, [`extract_message_key`](src/pipeline/fault_injection.py#L69-L79) extracts `entity_id` (e.g., `"station-baku"`), and [`replay_to_kafka`](src/pipeline/producer.py#L207-L219) passes `key=msg_key.encode("utf-8")` to `producer.produce(...)` with idempotent producer settings enabled ([`src/pipeline/producer.py`](src/pipeline/producer.py#L163-L171): `"enable.idempotence": True`, `"acks": "all"`).
- **Why 4 Partitions + `entity_id` Key:**
  - With 10 weather stations (`STATIONS` in [`src/pipeline/source.py`](src/pipeline/source.py#L32-L43)), 4 partitions distribute load across partitions so a consumer group can scale horizontally up to 4 parallel worker processes without idle partitions, while avoiding excessive partition metadata overhead on a single-broker KRaft cluster.
  - Keying by `entity_id` uses Kafka's deterministic `murmur2(key) % num_partitions` partitioner so all events for a given station always land in the **exact same partition**.
- **Ordering Guarantee:**
  - Kafka guarantees **strict FIFO offset ordering per partition, and therefore strict emission ordering per `entity_id`**. Because `"enable.idempotence": True` prevents broker-side reordering or duplicate appends during transient socket retries, any two events emitted for `station-baku` are consumed in the exact relative order they were produced.
  - No global ordering is guaranteed *across* different entities residing on different partitions — which is why watermarks are tracked independently **per `entity_id`** in [`TumblingWindowEngine`](src/pipeline/windowing.py#L77-L78) (`self._max_event_time_by_entity`), preventing a faster partition from prematurely closing windows on another partition.

---

## 2. What happens if the consumer is killed after the database write but before the offset commit? Which line of your code makes this safe?

- **Failure Scenario:**
  - In [`src/pipeline/consumer.py`](src/pipeline/consumer.py#L66-L73), automatic offset commits are disabled (`"enable.auto.commit": False`).
  - During each poll cycle, [`src/pipeline/consumer.py`](src/pipeline/consumer.py#L124) executes `processor.process_and_persist_messages(valid_kafka_msgs)` (which commits the PostgreSQL transaction at [`src/pipeline/repository.py`](src/pipeline/repository.py#L219): `self.conn.commit()`), and only afterward executes [`src/pipeline/consumer.py`](src/pipeline/consumer.py#L127): `consumer.commit(asynchronous=False)`.
  - If the consumer receives `SIGKILL` **after** `self.conn.commit()` (line 219 of `repository.py`) but **before** `consumer.commit(asynchronous=False)` (line 127 of `consumer.py`), PostgreSQL has durably persisted the batch, while Kafka still holds the previous committed offset. When the consumer restarts, Kafka **redelivers** that uncommitted batch of messages.
- **Exact Lines That Make Redelivery Safe (Zero Double-Counting, Zero Lost Data):**
  1. **State Hydration on Restart / Partition Assignment:** On startup ([`src/pipeline/processor.py`](src/pipeline/processor.py#L88)) and on partition assignment ([`src/pipeline/consumer.py`](src/pipeline/consumer.py#L84-L86)), [`PostgresRepository.load_recovery_state()`](src/pipeline/repository.py#L103-L148) reloads committed `window_aggregates`, `entity_watermarks`, and `processed_events` (`seen_event_ids`) into `TumblingWindowEngine.hydrate_state(...)` ([`src/pipeline/windowing.py`](src/pipeline/windowing.py#L96-L115)).
  2. **Event-ID Deduplication Guard Before Accumulation:** When a redelivered valid event arrives, [`src/pipeline/windowing.py`](src/pipeline/windowing.py#L134) (`if event.event_id in self._seen_event_ids:`) immediately returns `status="DUPLICATE"` ([`src/pipeline/processor.py`](src/pipeline/processor.py#L127-L129)), preventing `accumulator.add(...)` from incrementing `event_count` or `sum_value` a second time, backed in SQL by [`src/pipeline/repository.py`](src/pipeline/repository.py#L48-L52) (`INSERT INTO processed_events ... ON CONFLICT (event_id) DO NOTHING`).
  3. **Idempotent Absolute-State Upsert Keyed by `(window_start, entity_id)`:** [`UPSERT_WINDOW_SQL` in `src/pipeline/repository.py`](src/pipeline/repository.py#L16-L26) writes absolute window snapshots rather than relative `event_count + 1` increments:
     ```sql
     ON CONFLICT (window_start, entity_id) DO UPDATE SET
         event_count = EXCLUDED.event_count,
         sum_value   = EXCLUDED.sum_value,
         avg_value   = EXCLUDED.avg_value,
         updated_at  = NOW();
     ```
  4. **Idempotent Late-Event & Dead-Letter Conflict Clauses:** Redelivered late events and malformed messages are guarded by `ON CONFLICT (event_id) DO NOTHING` ([`src/pipeline/repository.py`](src/pipeline/repository.py#L28-L36)) and deterministic SHA-256 `ON CONFLICT (message_fingerprint) DO NOTHING` ([`src/pipeline/validation.py`](src/pipeline/validation.py#L23-L30), [`src/pipeline/repository.py`](src/pipeline/repository.py#L38-L46)).
- **Empirical Verification:** In our CI end-to-end crash test ([`.github/workflows/ci.yml`](.github/workflows/ci.yml#L49-L61)), `docker kill -s KILL pipeline-consumer` killed the running consumer mid-stream with **99 messages** committed to PostgreSQL but uncommitted in Kafka; upon restart, all 99 redeliveries were skipped cleanly and `pipeline.verify` confirmed an exact 300/300 window match (`max |avg_diff| = 1.78e-15`).

---

## 3. How does your pipeline decide that a window is closed, and what happens to an event that arrives after that point?

- **Window Assignment & Watermark Definition:**
  - Every valid event timestamp $t$ (UTC) is mapped by [`TumblingWindowEngine.assign_window`](src/pipeline/windowing.py#L88-L94) to the fixed 60-second interval $[W_{\text{start}}, W_{\text{end}})$ where $W_{\text{start}} = \lfloor t / 60 \rfloor \times 60$ and $W_{\text{end}} = W_{\text{start}} + 60\text{ s}$.
  - In [`TumblingWindowEngine.process_event`](src/pipeline/windowing.py#L148-L157), the engine updates the per-entity maximum observed event time $T_{\max}(e) = \max(T_{\max,\text{prev}}(e), t)$ and computes the event-time watermark (`allowed_lateness` $L = 30\text{ s}$ for `M2026200724`):
    $$\text{watermark}(e) = T_{\max}(e) - 30\text{ s}$$
- **Window Closure Rule:**
  - Defined at [`src/pipeline/windowing.py`](src/pipeline/windowing.py#L123-L128) (`is_window_closed`) and enforced at [`src/pipeline/windowing.py`](src/pipeline/windowing.py#L160):
    ```python
    if window_end <= watermark:
    ```
    Equivalently, window $[W_{\text{start}}, W_{\text{end}})$ is **closed** as soon as the entity's observed event time reaches $T_{\max}(e) \ge W_{\text{end}} + 30\text{ s}$.
  - If an out-of-order event arrives **before** that threshold ($W_{\text{end}} > \text{watermark}(e)$), it falls within the 30-second lateness allowance and updates the open window accumulator at [`src/pipeline/windowing.py`](src/pipeline/windowing.py#L183-L202), triggering an upsert to `window_aggregates`.
- **What Happens After Window Closure:**
  - When `window_end <= watermark` evaluates to `True` ([`src/pipeline/windowing.py`](src/pipeline/windowing.py#L160-L181)), the engine **does not touch `_windows[(window_start, entity_id)]`**. Instead, it constructs a `LateEventRecord` capturing `event_id`, `entity_id`, `event_time`, `temperature_c`, `window_start`, `window_end`, `watermark_at_arrival`, and `lateness_seconds = (max_ts - window_end).total_seconds()`, returning `status="LATE"`.
  - [`StreamProcessor.process_and_persist_messages`](src/pipeline/processor.py#L141-L145) appends the record to `batch.late_events`, and [`PostgresRepository.commit_batch`](src/pipeline/repository.py#L175-L191) inserts it into the separate `late_events` table ([`sql/001_init.sql`](sql/001_init.sql#L19-L32)). Thus, expired late events are neither silently discarded nor mixed into closed window results.

---

## 4. What delivery guarantee does your pipeline provide, and what would you change to strengthen it?

- **Current Guarantee — At-Least-Once Transport with Effectively-Once (Idempotent) Sink Materialization:**
  - **Producer → Kafka:** At-least-once delivery with broker-level per-session deduplication via `"enable.idempotence": True` and `"acks": "all"` ([`src/pipeline/producer.py`](src/pipeline/producer.py#L163-L171)), waiting on `producer.flush()` and checking `delivery_errors` ([`src/pipeline/producer.py`](src/pipeline/producer.py#L224-L231)).
  - **Kafka → Consumer → PostgreSQL:** **At-least-once** message delivery from Kafka (because `consumer.commit(asynchronous=False)` at [`src/pipeline/consumer.py`](src/pipeline/consumer.py#L127) runs strictly *after* `self.conn.commit()` at [`src/pipeline/repository.py`](src/pipeline/repository.py#L219), and any failed DB commit rolls back both PostgreSQL and in-memory accumulators via `self.rehydrate_from_sink()` at [`src/pipeline/processor.py`](src/pipeline/processor.py#L147-L152)). Combined with deterministic `event_id` deduplication (`processed_events`), SHA-256 dead-letter fingerprinting (`dead_letter_events`), and `(window_start, entity_id)` upserts (`window_aggregates`), the PostgreSQL tables achieve **effectively-once state materialization**.
- **What I Would Change to Strengthen It in Production:**
  1. **Store Kafka Offsets Atomically Inside the Same PostgreSQL Transaction:** Currently, PostgreSQL state and Kafka `__consumer_offsets` live in two separate systems (creating the crash window that requires the `processed_events` deduplication table, which grows linearly with unique events). Storing `kafka_consumer_offsets(consumer_group, topic, partition PRIMARY KEY, committed_offset)` inside the **exact same PostgreSQL transaction** as `window_aggregates` and calling `consumer.seek(...)` from PostgreSQL on `on_assign` eliminates dual-system coordination entirely and lets us bound or drop `processed_events` for offset-replay recovery.
  2. **Zombie-Fencing / Optimistic Concurrency on Consumer Group Rebalances:** During a slow rebalance or GC pause, a zombie consumer instance could commit a stale batch to PostgreSQL before learning its partition was revoked. Passing the Kafka consumer-group `generation_id` / partition leader epoch into PostgreSQL and rejecting writes with a `WHERE epoch >= current_epoch` fencing check prevents split-brain writes across concurrent consumer instances.
  3. **Multi-Broker Replication & `min.insync.replicas=2`:** In [`docker-compose.yml`](docker-compose.yml#L12-L15), single-node KRaft uses `replication_factor=1`. Deploying a 3-broker cluster with `replication.factor=3` and `min.insync.replicas=2` protects committed Kafka messages against broker disk failure.

---

## 5. Throughput Measurements & Bottleneck Analysis

### How Throughput Was Measured

Throughput was measured using [`src/pipeline/benchmark.py`](src/pipeline/benchmark.py#L1-L194) inside the Docker Compose environment (`apache/kafka:3.8.1`, `postgres:16-alpine`, `python:3.12-slim`) over a `15,000`-event seeded stream (`8%` late, `2%` malformed across `4` partitions and `10` entities):
1. **Pure-Python CPU baseline (`benchmark_in_memory_cpu`):** Runs `validate_raw_message` + `TumblingWindowEngine.process_event` over all `15,000` lines in memory using `time.perf_counter()`.
2. **Full Containerized Pipeline (`benchmark_end_to_end_pipeline`):** Provisions an isolated 4-partition topic, truncates PostgreSQL tables, replays all `15,000` messages at `REPLAY_SPEED=0` (`acks="all"`, `enable.idempotence=True`), and measures wall-clock time until the consumer validates, aggregates, commits every PostgreSQL transaction, and synchronously commits the final Kafka offset across `batch_size` $\in \{1, 100, 500\}$.

### Empirical Results

| Configuration | Producer → Kafka | Consumer + PG + Sync Offset Commit | Full End-to-End Rate |
| :--- | ---: | ---: | ---: |
| **In-Memory CPU Only** | — | — | **106,888 events/sec** |
| **`CONSUMER_BATCH_SIZE = 1`** | 194,745 events/sec | 1,187 events/sec | **1,174 events/sec** |
| **`CONSUMER_BATCH_SIZE = 100` (Default)** | 211,536 events/sec | 17,164 events/sec | **14,878 events/sec** |
| **`CONSUMER_BATCH_SIZE = 500`** | 197,329 events/sec | 20,540 events/sec | **17,282 events/sec** |

### What Limits It

- **Primary Bottleneck — Synchronous Durability Round-Trips (WAL `fsync` + Offset Commit RPC):** At `batch_size=1`, every message triggers `self.conn.commit()` (forcing a PostgreSQL WAL disk flush) followed by `consumer.commit(asynchronous=False)` (a blocking network RPC to Kafka's `__consumer_offsets` partition). Those two sequential barriers take ~`0.84 ms` combined, capping single-message throughput at **1,174 events/sec** (< 1.2% of Python CPU capacity).
- **Secondary Bottleneck at Large Micro-Batches (`batch_size=500` → 20,540 events/sec sink rate):** Once micro-batching amortizes commit barriers by **17.3×**, execution time is dominated by `psycopg` `cur.executemany(...)` statement round-trips and PostgreSQL B-tree primary-key maintenance across `window_aggregates`, `processed_events`, and `entity_watermarks`. Replacing `executemany` with single-query `UNNEST(...)` bulk array upserts and scaling to 4 parallel consumer instances (one per partition) would push throughput well past `50,000+` events/sec.
