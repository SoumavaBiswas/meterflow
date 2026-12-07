# Scalability Analysis (10× Traffic, 500M Events, 10,000 Tenants)

This document analyzes what breaks first in MeterFlow when scaling **10×** from the current baseline (`2,087 events/sec` API acceptance, `50.1M` events, `30` tenants, `6` Kafka partitions on a single KRaft broker with `1` consumer replica, `1` PostgreSQL primary) to **`~20,000+ events/sec`**, **`500M` events**, and **`1,000–10,000` tenants**.

> **Measured vs. Projected**: Baseline figures (`2,087.1 events/sec`, `23 GB` DB size, `52.18 req/sec` mixed reads) are **directly measured**. Failure modes and scaling targets at 10× / 500M / 10k tenants are **architectural projections** grounded in the measured system behavior.

---

## 1. Bottleneck-by-Bottleneck Analysis

### 1.1 FastAPI API Capacity
- **Why it becomes a bottleneck**: Each `POST /api/v1/ingest/events` batch performs JWT/API-key auth (`open_rls_session` `SELECT`), JSON/Pydantic validation across up to 500 items, Kafka `publish_batch`, and a PostgreSQL `INSERT` into `ingestion_records`. At 10× traffic (~20k events/sec = 400 batches/sec at 50/batch), 4 Uvicorn Python workers on 8 threads hit CPU saturation on JSON/Pydantic parsing and asyncio event-loop scheduling.
- **How to detect / Metrics**: Uvicorn request queue depth, HTTP p95/p99 latency rising above 1s, worker CPU 100% (`docker stats` / Prometheus `http_request_duration_seconds`).
- **User experience**: Ingestion timeouts (`504`/`429`) and dashboard UI slowdowns when API workers are shared between ingestion and dashboard reads.
- **Immediate mitigation**: Split `ingest` API and `dashboard` API into separate Uvicorn worker pools/deployments so ingestion bursts cannot starve dashboard users.
- **Long-term solution**: Horizontally autoscale stateless `ingest` API pods behind an L7 load balancer, switch JSON serialization to `orjson`, and cache non-revoked API key lookups with event-driven invalidation (Redis pub/sub on revoke).
- **Trade-offs**: Separate deployments and cache invalidation add operational moving parts; stateless API scaling alone **does not** relieve downstream Kafka or PostgreSQL write limits.

### 1.2 Kafka Partitions and Broker Throughput
- **Why it becomes a bottleneck**: Today `meterflow.usage.events` has **6 partitions** (`KAFKA_NUM_PARTITIONS=6`, `ReplicationFactor=1`) on a single KRaft broker with **1 consumer replica**. At 10× traffic, 6 partitions cap maximum consumer parallelism at 6 workers, a single broker limits disk/network I/O, and replication factor 1 risks data loss on disk failure.
- **How to detect / Metrics**: Increasing consumer group lag (`total_lag` on `/admin/kafka`), broker network/disk I/O saturation, `Produce` request latency spikes.
- **User experience**: `Ingestion Activity` shows events stuck in `acked_by_kafka` for minutes before appearing in `Event Explorer`.
- **Immediate mitigation**: Scale `meterflow-consumer` replicas up to `6` (`docker compose up -d --scale consumer=6`) and alter `meterflow.usage.events` to `12–32` partitions if needed.
- **Long-term solution**: Multi-broker Kafka cluster (3+ brokers, `replication.factor=3`, `min.insync.replicas=2`, `acks=all`) with pre-provisioned partition counts (e.g., 64 partitions).
- **Trade-offs**: Higher replication increases producer latency (`acks=all` across AZs) and broker storage cost (3×).

### 1.3 Hot Tenant Partition Skew
- **Why it becomes a bottleneck**: Currently `key=str(tenant_id)` routes all events for one tenant to a single Kafka partition. A single enterprise whale generating 50% of platform traffic saturates one partition and one consumer worker while other consumers sit idle.
- **How to detect / Metrics**: Per-partition lag skew in `partition_lags` (`/admin/kafka`), uneven consumer CPU utilization, top-tenant share in `top_tenants_by_volume`.
- **User experience**: The noisy-neighbor tenant (and any smaller tenants hashed to the same partition) experiences delayed persistence and stale analytics.
- **Immediate mitigation**: Increase partition count so smaller tenants spread more thinly.
- **Long-term solution**: **Tenant virtual sharding** — hash `f"{tenant_id}:{shard}"` (where `shard = hash(event_id) % N` or round-robin per batch for high-volume tenants). Only strict per-event ordering is traded for parallel throughput across N partitions.
- **Trade-offs**: Events for a single tenant may persist slightly out of arrival order across shards; since MeterFlow orders analytics by `occurred_at` and deduplicates by `(tenant_id, event_id, occurred_at)`, virtual sharding is safe.

### 1.4 Consumer Processing Capacity
- **Why it becomes a bottleneck**: A single Python `aiokafka` consumer process executes sequential micro-batches (`persist_events_batch()`), bound by single-threaded JSON decoding and waiting for each PostgreSQL transaction commit before fetching the next batch.
- **How to detect / Metrics**: `total_lag` climbing monotonically during peak load; `consumer_heartbeats` showing flat `processed_count` rate while Kafka `end_offset` climbs.
- **User experience**: Delayed visibility in `Usage Analytics` and `Event Explorer`; eventual consistency lag widens from milliseconds to minutes.
- **Immediate mitigation**: Scale consumer replicas up to match Kafka partition count (`1` consumer per partition) and tune `max_records=2000`.
- **Long-term solution**: Decouple Kafka fetch from PostgreSQL batch writers via an internal bounded async worker pool per consumer (partition-keyed) or move hot ingestion sinks to Go/Rust workers using PostgreSQL binary `COPY` into staging tables + `INSERT ... SELECT ON CONFLICT`.
- **Trade-offs**: In-process async concurrency complicates offset commit ordering (must commit offsets only after all in-flight batches at or below that offset commit to PostgreSQL).

### 1.5 PostgreSQL Write Throughput
- **Why it becomes a bottleneck**: **Adding more FastAPI or consumer replicas will NOT solve a saturated PostgreSQL primary.** Every ingested event currently triggers: (a) an `ingestion_records` insert in the API, (b) a `usage_events` insert + 7 index updates in the consumer, (c) `usage_hourly_rollups` + `usage_daily_rollups` upserts, and (d) an `ingestion_records` `UPDATE` (`WHERE event_id IN (...)`). At 20k events/sec, index maintenance and `ingestion_records` random `UPDATE` WAL amplification saturate primary disk IOPS and WAL writer bandwidth.
- **How to detect / Metrics**: PostgreSQL `WALWriteLock` / `DataFileWrite` wait events in `pg_stat_activity`, high `checkpoint_sync_time`, `iowait%`, replication lag, and consumer batch commit time climbing past 500ms.
- **User experience**: Consumer lag spikes; `/ingest/events` slows down or fails if `ingestion_records` inserts contend with consumer `UPDATE`s.
- **Immediate mitigation**: Remove the per-event `ingestion_records` row write for normal successful events (or sample / keep only failures & recent 24h in an unlogged/partitioned ring buffer), cutting PostgreSQL write IOPS by **>50%**.
- **Long-term solution**: Partition `ingestion_records` (or move transient pipeline status to Redis/TTL store), write `usage_events` via `COPY` staging + set-based merge, or shard PostgreSQL by `tenant_id` (e.g., Citus / application-level tenant shards) once a single primary's NVMe IOPS ceiling is reached.
- **Trade-offs**: Dropping synchronous `ingestion_records` writes trades per-event pre-persistence tracking for 2×+ write headroom; sharding PostgreSQL introduces cross-shard complexity for `Platform Overview`.

### 1.6 PostgreSQL Indexes & Storage Growth (50M → 500M Events)
- **Why it becomes a bottleneck**: At 50M rows (`23 GB`), 6 B-tree indexes + 1 BRIN index already consume ~50%+ of total DB size. At **500M events (~230 GB)**, active partition B-tree indexes exceed `shared_buffers`, causing index page thrashing (random disk reads) on inserts and reads.
- **How to detect / Metrics**: `pg_stat_database` cache hit ratio dropping below `99%`, `pg_relation_size` of leaf indexes exceeding RAM, increasing `Buffers: read` in `EXPLAIN (ANALYZE, BUFFERS)`.
- **User experience**: Gradual degradation of write throughput and `Event Explorer` p95 latency.
- **Immediate mitigation**: Switch `usage_events` partitions from **7-day** to **1-day** (daily partitions) so each hot partition stays under ~5–15M rows and fits comfortably in `shared_buffers`. Drop redundant indexes (e.g., evaluate replacing `ix_usage_events_persisted_at` B-tree with `BRIN` or reading 15m throughput from recent 1-minute rollups).
- **Long-term solution**: Compress/offload partitions older than 30–90 days to object storage (Parquet on S3) or a columnar analytical store while retaining `usage_daily_rollups` / `usage_hourly_rollups` in PostgreSQL.
- **Trade-offs**: More partitions (e.g., 90 daily partitions) increase query planning time (`Planning Time` scaled to `27ms` on 24 partitions in our `EXPLAIN`), requiring strict partition-pruning predicates (`occurred_at >= ...`) on `Event Explorer`.

### 1.7 Idempotency Registry Growth
- **Why it becomes a bottleneck**: `uq_usage_events_tenant_event_id UNIQUE (tenant_id, event_id, occurred_at)` lives across all partitions. While partition-local uniqueness keeps per-partition index size bounded, late-arriving duplicates with a modified `occurred_at` spanning across weeks are not caught if `occurred_at` drifts across partition boundaries, and maintaining a wide 3-column unique B-tree index on every partition is expensive in RAM/IOPS.
- **How to detect / Metrics**: Index size of `*_tenant_id_event_id_occurred_at_key` vs. `shared_buffers`; `idx_blks_read` climbing during `INSERT ... ON CONFLICT`.
- **User experience**: Slower consumer batch commits during backfills or retries.
- **Immediate mitigation**: Partition daily so active unique index stays RAM-resident.
- **Long-term solution**: Enforce a bounded deduplication window (e.g., 7 days) using a dedicated Redis/RocksDB bloom+KV deduplication cache or a compact 7-day unpartitioned/ring-partitioned `event_dedup` table `(tenant_id, event_id)`, dropping the global unique B-tree from historical partitions.
- **Trade-offs**: Late duplicates older than the dedup window would no longer be deduplicated without checking cold storage.

### 1.8 Connection-Pool Saturation
- **Why it becomes a bottleneck**: Current pool settings allow up to `45` connections per Uvicorn worker (`4 × 45 = 180`) + consumer + admin connections (`max_connections=300`). Scaling API pods horizontally (`10` pods × `4` workers × `45` = `1,800` connections) will immediately exhaust PostgreSQL `max_connections` and degrade PostgreSQL due to context-switching overhead.
- **How to detect / Metrics**: `SQLAlchemy TimeoutError` (`QueuePool limit overflow`), `pg_stat_activity` count hitting `max_connections`, high `idle in transaction` counts.
- **User experience**: `500`/`503` errors across both ingestion and dashboards during traffic spikes.
- **Immediate mitigation**: Reduce per-worker `pool_size` (`10`) and deploy **PgBouncer in transaction-pooling mode**.
- **Long-term solution**: PgBouncer / Odyssey transaction pooling in front of PostgreSQL primary & read replicas. **Compatibility note**: MeterFlow already uses `set_config(..., is_local=true)` (`SET LOCAL`) inside explicit transactions, which is **100% compatible with PgBouncer transaction pooling**!
- **Trade-offs**: Disables session-level prepared statements unless PgBouncer >= 1.21 protocol-level prepared statement support is enabled (`statement_cache_size=0` in `asyncpg` otherwise).

### 1.9 Read-Heavy Analytics Queries & Large Time-Range Scans
- **Why it becomes a bottleneck**: At 1,000–10,000 tenants and 500M events:
  - `usage_hourly_rollups` grows to `~15M–150M` rows; `usage_daily_rollups` grows to `~600k–6M` rows.
  - Cross-tenant `GET /api/v1/admin/overview` scanning `usage_daily_rollups` across 6M rows on every admin page load will exceed 1–2 seconds; tenant `Usage Analytics` querying 1-year hourly ranges will scan tens of thousands of rows per tenant.
  - `Event Explorer` querying multi-week arbitrary `start_date`/`end_date` triggers exact `SELECT COUNT(*)` (`tenant.py` / `admin.py`), which scans millions of rows when `start_date`/`end_date` are provided!
- **How to detect / Metrics**: Slow query logs (`log_min_duration_statement = 200ms`), elevated read p95/p99 latencies, CPU spikes on PostgreSQL primary during dashboard refreshes.
- **User experience**: Slow dashboard loads and read contention slowing down concurrent ingestion writes.
- **Immediate mitigation**: Route read-only analytics (`/admin/overview`, `/admin/tenants`, `/admin/events`, `/tenant/analytics`) to **PostgreSQL Read Replicas**, add `usage_monthly_rollups` + `platform_daily_rollups` (pre-aggregated across all tenants), and cap/estimate `COUNT(*)` for arbitrary date-range filters (`EXPLAIN` estimate or `LIMIT 10001` "10,000+" cap).
- **Long-term solution**: Separate analytical workloads completely by streaming Kafka (`meterflow.usage.events`) in parallel to a **columnar analytical engine (ClickHouse or Apache Pinot / DuckDB)** for arbitrary ad-hoc multi-month aggregations, attributes filtering, and high-cardinality slicing, keeping PostgreSQL focused on transactional ingestion, RBAC, API keys, and recent-window operational lookups.
- **Trade-offs**: Dual-store architecture introduces cross-system operational complexity and eventual-consistency lag between PostgreSQL and ClickHouse, plus requires enforcing tenant scoping (`WHERE tenant_id = ...`) in the analytical query layer since PostgreSQL RLS does not cover ClickHouse.

### 1.10 Database Maintenance & Partition Management
- **Why it becomes a bottleneck**: Without automated partition rotation, `usage_events_default` catches all events once `+35d` passes, growing into an unpruned giant table. Simultaneously, `autovacuum` running on 500M rows with default settings falls behind on `FREEZE` / dead-tuple cleanup (`ingestion_records`, `usage_hourly_rollups`), risking transaction ID wraparound or table bloat.
- **How to detect / Metrics**: Non-zero row count in `usage_events_default`, `n_dead_tup` climbing in `pg_stat_user_tables`, `age(relfrozenxid)` approaching `autovacuum_freeze_max_age`.
- **User experience**: Sudden autovacuum I/O storms causing write latency spikes.
- **Immediate mitigation**: Schedule a daily partition-manager cron (or `pg_partman`) to pre-create partitions 30 days ahead and detach/drop expired ones; tune `autovacuum_vacuum_cost_limit` and per-table fillfactors (`fillfactor=90` on rollup tables for HOT updates).
- **Long-term solution**: Automated lifecycle manager (`pg_partman` + S3 cold archival).

### 1.11 Observability & Audit Overhead
- **Why it becomes a bottleneck**: Currently `admin_audit_logs` inserts a row synchronously on every admin GET request, and `get_broker_lag_info()` runs Kafka admin calls from inside API workers. At high admin concurrency or automated polling, synchronous audit writes add latency and table growth.
- **How to detect / Metrics**: `admin_audit_logs` size and write rate; `/admin/kafka` latency spikes when Kafka metadata slows down.
- **User experience**: Slower admin dashboard responsiveness.
- **Immediate mitigation**: Keep the 5s lag cache (`KafkaService`) and batch/async-buffer read audit logs (or keep synchronous audit strictly for mutations + sampled/async queue for reads).
- **Long-term solution**: Dedicated Prometheus/OpenTelemetry metrics exporter + Kafka lag exporter (`kafka_exporter`) scraping outside request paths, plus partitioned `admin_audit_logs`.

---

## 2. Scaling Summary Matrix

| Target Scale | Primary Bottlenecks | Required Architectural Changes |
| --- | --- | --- |
| **50M → 500M events** | Index RAM fit, `Planning Time` across partitions, `COUNT(*)` on date filters, `usage_hourly_rollups` size | Daily partitions + `pg_partman`, `usage_monthly_rollups` + `platform_daily_rollups`, cursor pagination + bounded counts, cold archival to Parquet/ClickHouse |
| **30 → 1,000–10,000 tenants** | `admin/overview` & `admin/tenants` rollup scans, `api_keys` / `users` lookups, hot-row locks on `ingestion_stage_rollups` for top tenants | `platform_daily_rollups` table (O(days) independent of tenant count!), PgBouncer transaction pooling, read replicas for dashboard reads |
| **2k → 20k+ events/sec (10× traffic)** | Single consumer replica, single-broker Kafka (`RF=1`), PostgreSQL primary `ingestion_records` + index write saturation, API worker CPU | 32–64 Kafka partitions + multi-broker KRaft, horizontal consumer pool + virtual tenant sharding, trim per-event `ingestion_records` churn, separate `ingest` vs. `dashboard` API pods |
