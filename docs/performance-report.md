# Performance Report

All numbers labeled **Measured** below were observed directly against the live Docker Compose stack on this host with **50,128,100 persisted events** in PostgreSQL 16. Estimates or projections are explicitly separated in Section 5.

---

## 1. Environment & Hardware (Measured)

- **Host CPU**: Intel Core i5-10310U @ 1.70 GHz (4 physical cores / 8 logical threads)
- **Host Memory**: 38 GiB RAM
- **Deployment**: Single-node Docker Compose running 5 containers:
  - `meterflow-postgres` (`postgres:16-alpine`, `shm_size=2gb`, `max_connections=300`, `shared_buffers=2GB`, `effective_cache_size=8GB`, `work_mem=32MB`, `maintenance_work_mem=512MB`, `max_wal_size=4GB`)
  - `meterflow-kafka` (`apache/kafka:3.8.1`, KRaft single-broker, topic `meterflow.usage.events` with `1` partition, `ReplicationFactor: 1`)
  - `meterflow-backend` (`uvicorn app.main:app --workers 4`, SQLAlchemy pool `pool_size=20, max_overflow=25` per worker)
  - `meterflow-consumer` (`python -m app.consumer_worker`, `getmany(timeout_ms=50, max_records=1000)`)
  - `meterflow-frontend` (Nginx SPA)

---

## 2. Dataset Size & Historical Seeding (Measured)

- **Tenants**: `30` active tenants across `enterprise`, `pro`, `starter`, and `free` plans with power-law skew (`pow(random(), 1.65)`).
- **Seeded `usage_events` volume**: `50,000,000` initial rows across `16` active weekly partitions (total `24` partitions including future weeks + default), plus `128,100` post-seed events = **`50,128,100` persisted events**.
- **Pre-aggregated rollups**:
  - `usage_hourly_rollups`: `455,800` rows
  - `usage_daily_rollups`: `19,110` rows
- **Total PostgreSQL Database Size (`pg_database_size`)**: **`23 GB`**
- **Bulk Seed Generation Throughput (`seed_50m.py` 50M row `INSERT` phase across 6 parallel workers)**: `109,262 rows/sec` sustained (~`457.6s` for 50,000,000 rows); `ix_usage_events_occurred_desc` build + `ANALYZE` across all tables completed in ~`30s` (`task-302`).

---

## 3. Mixed Read/Write Concurrency Benchmark (Measured)

### Test Methodology
Executed [benchmark_concurrency.py](../backend/app/benchmark_concurrency.py) against `http://127.0.0.1:8100` with `KAFKA_ENABLED=true`:
- **Write workload**: `32` concurrent async writers × `20` batches × `50` events/batch = **`32,000` events** (`640` `POST /api/v1/ingest/events` calls) spread across 5 tenant API keys.
- **Read workload (concurrent with writes)**: `32` concurrent async readers × `25` requests = **`800` GET requests** across `/tenant/overview`, `/tenant/analytics`, `/tenant/events`, `/tenant/ingestion`, `/admin/overview`, `/admin/tenants`, and `/admin/events`.

### Before vs. After Optimization Results (Measured)

| Metric | Initial Baseline | Round 1 (Desc Index + Batch Kafka + Lag Cache + Advisory Lock) | Round 2 (+ `usage_daily_rollups`) |
| --- | --- | --- | --- |
| **Total Elapsed** | `178.95s` | `32.92s` | **`15.33s`** |
| **Write Batches Succeeded** | `640 / 640` (`0` errors) | `640 / 640` (`0` errors) | **`640 / 640` (`0` errors)** |
| **API-Acceptance Throughput** | `178.8 events/sec` | `972.2 events/sec` | **`2,087.1 events/sec`** |
| **Write Batch Avg** | `765 ms` | `753.4 ms` | **`559.2 ms`** |
| **Write Batch p50** | *Not recorded* | `740.4 ms` | **`392.5 ms`** |
| **Write Batch p95** | `2,490 ms` | `1,267.6 ms` | **`1,810.5 ms`** |
| **Write Batch p99** | `4,579 ms` | `3,627.2 ms` | **`2,843.1 ms`** |
| **Read Requests Succeeded** | `768 / 800` (**`32` errors / 4.0%**) | `800 / 800` (`0` errors) | **`800 / 800` (`0` errors)** |
| **Read Throughput** | ~`4.3 req/sec` | `24.30 req/sec` | **`52.18 req/sec`** |
| **Read Latency Avg** | `1,308 ms` | `959.9 ms` | **`545.9 ms`** |
| **Read Latency p50** | *Not recorded* | `625.1 ms` | **`399.4 ms`** |
| **Read Latency p95** | `5,040 ms` | `2,787.4 ms` | **`1,570.8 ms`** |
| **Read Latency p99** | `10,446 ms` | `6,485.5 ms` | **`2,483.5 ms`** |

- **Consumer Persistence Verification**: `meterflow-consumer` (`worker-d7e5b81f39ff-1`) persisted all `32,000` benchmark events into PostgreSQL with `failed_count = 0` and `last_lag = 0`.
- **Live Simulation (`POST /api/v1/admin/performance/run`, `100` events, `batch_size=25`, `kafka_pipeline`)**: `21.92 ms` total, **`4,561.42 events/sec`** publish rate, `avg 5.36 ms`, `p95 10.69 ms`, `0` failures.

---

## 4. Single-Client Endpoint & PostgreSQL Query Latency (Measured)

Measured with 5 sequential requests per endpoint against the live 50.1M-row stack:

| Endpoint | Min (ms) | Avg (ms) | Max (ms) | Primary Backing Query |
| --- | --- | --- | --- | --- |
| `GET /api/v1/tenant/events?page=1&page_size=20` | `12.1` | **`12.4`** | `12.7` | Partitioned `usage_events` (`ix_usage_events_tenant_occurred`) + `usage_daily_rollups` total |
| `GET /api/v1/tenant/analytics` | `21.7` | **`24.3`** | `28.6` | `usage_daily_rollups` (`tenant_id`) |
| `GET /api/v1/admin/kafka` | `15.3` | **`24.9`** | `38.7` | Cached Kafka lag (5s TTL) + `consumer_heartbeats` + `dlq_events` |
| `GET /api/v1/admin/system-health` | `24.5` | **`25.7`** | `28.3` | `pg_database_size`, `pg_class` RLS check, `ingestion_stage_rollups` |
| `GET /api/v1/admin/events?page=1&page_size=20` | `22.5` | **`26.8`** | `29.6` | `ix_usage_events_occurred_desc` Merge Append + `usage_daily_rollups` total |
| `GET /api/v1/admin/tenants` | `31.2` | **`35.9`** | `40.5` | `tenants` + `usage_daily_rollups` |
| `GET /api/v1/tenant/ingestion?page=1&page_size=20` | `36.0` | **`36.6`** | `37.0` | `ingestion_stage_rollups` + `ingestion_records` |
| `GET /api/v1/tenant/overview` | `25.7` | **`50.3`** | `58.2` | `usage_daily_rollups` + `usage_events` limit 8 + `ingestion_stage_rollups` |
| `GET /api/v1/admin/overview` | `82.7` | **`94.0`** | `108.9` | `usage_daily_rollups` + 15m `persisted_at` index + `admin_audit_logs` |

Direct PostgreSQL `EXPLAIN (ANALYZE, BUFFERS)` timings under `meterflow_app` RLS:
- `usage_events ORDER BY occurred_at DESC LIMIT 20` (`platform_admin`): **`10,180.4 ms` → `3.7 ms`** after adding `ix_usage_events_occurred_desc`.
- `usage_events WHERE tenant_id = ... ORDER BY occurred_at DESC LIMIT 20` (`tenant_user`): **`0.66 ms`** execution time.
- `usage_events WHERE persisted_at >= now() - '15m'` (`platform_admin`): **`0.54 ms`** execution time.

---

## 5. Measured Results vs. Unmeasured Estimates

- **Directly Measured**: All benchmark metrics in Sections 1–4 (API throughput of `2,087.1 events/sec`, read throughput of `52.18 req/sec`, `0` errors across 800 reads & 640 write batches, consumer `last_lag = 0`, endpoint latencies `12.4–94.0 ms`, DB size `23 GB`, `50,128,100` persisted events).
- **Not Independently Measured**:
  - Peak isolated Kafka-only broker throughput and isolated `meterflow-consumer` sustained events/sec without concurrent API/PostgreSQL contention on this host were not benchmarked separately (`consumer_worker` kept pace with the `32,000`-event burst at `2,087 events/sec` acceptance with `last_lag = 0` observed ~15s after benchmark end).
  - Multi-node horizontal scaling behavior (multiple Kafka brokers/partitions, PgBouncer, and PostgreSQL read replicas) is analyzed architecturally in [scalability-analysis.md](scalability-analysis.md) and has not been benchmarked on a multi-node cluster.
