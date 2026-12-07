# MeterFlow

**MeterFlow** is a fictional multi-tenant usage-metering and event ingestion platform built to demonstrate high-throughput event ingestion, Kafka stream processing, PostgreSQL range partitioning with Row-Level Security (RLS), role-based access control (RBAC), and sub-100ms analytics across **50M+ events**.

## Stack

- **Backend**: Python 3.12, FastAPI, Uvicorn (4 workers), SQLAlchemy 2.0 (async), `asyncpg`
- **Database**: PostgreSQL 16 (weekly range partitioning, RLS, JSONB, BRIN + B-tree indexes)
- **Streaming**: Apache Kafka 3.8.1 (KRaft, 6 partitions on `meterflow.usage.events`, `aiokafka`)
- **Frontend**: React 18, TypeScript, Vite, Tailwind CSS, Nginx

---

## Setup & Commands

### One-Command Local Startup
```bash
docker compose up --build -d
```
- Automatically creates schemas, partitions, RLS policies, and seeds demo accounts/events on an empty dev database (`APP_ENV=development`).
- **URLs**: Frontend `http://localhost:3100` · API & OpenAPI `http://localhost:8100/docs` · Postgres `localhost:5435` · Kafka `localhost:9094`.

### Demo Accounts (Local Dev Only)
| Role | Email | Password | Tenant |
| --- | --- | --- | --- |
| `platform_admin` | `admin@meterflow.local` | `Admin!MeterFlow2026` | Platform-wide |
| `tenant_user` | `alice@acme.local` | `Tenant!MeterFlow2026` | Acme Cloud (`enterprise`) |
| `tenant_user` | `bob@nova.local` | `Tenant!MeterFlow2026` | Nova AI (`pro`) |
| `tenant_user` | `carol@helios.local` | `Tenant!MeterFlow2026` | Helios Robotics (`starter`) |

### Seed 50M Events, Benchmark & Test
```bash
# 1. Seed 50,000,000 events across 30 tenants
cd backend && KAFKA_ENABLED=false .venv/bin/python -m app.seed_50m --total-events 50000000 --workers 6 --chunk-size 500000

# 2. Run 32-writer / 32-reader mixed concurrency benchmark
.venv/bin/python -m app.benchmark_concurrency --base-url http://127.0.0.1:8100 --write-workers 32 --read-workers 32 --batches-per-writer 20 --events-per-batch 50 --reads-per-reader 25

# 3. Run automated RBAC / RLS / isolation tests on isolated DB (never run against 50M DB)
docker exec meterflow-postgres psql -U meterflow_owner -d postgres -c "CREATE DATABASE meterflow_test OWNER meterflow_owner;"
DATABASE_URL="postgresql+asyncpg://meterflow_app:dev_app_password_change_me@localhost:5435/meterflow_test" \
ADMIN_MIGRATION_DATABASE_URL="postgresql+asyncpg://meterflow_owner:dev_owner_password_change_me@localhost:5435/meterflow_test" \
.venv/bin/pytest -v
```

---

## Key Decisions

1. **Weekly Partitioning + Multi-Tier Rollups**: `usage_events` is range-partitioned weekly (`RANGE (occurred_at)`) with `ix_usage_events_occurred_desc` for fast cross-tenant paging. Overview and analytics read from atomically maintained `usage_hourly_rollups`, `usage_daily_rollups`, and 16-shard `ingestion_stage_rollups`.
2. **Defense-in-Depth Multi-Tenancy**: Separate JWT (`dashboard_session`) vs `X-API-Key` (SHA-256 hashed) auth, session-derived `tenant_id` (`403` on parameter/header/body tampering), and PostgreSQL RLS (`ENABLE` + `FORCE`) enforced under non-superuser `meterflow_app` via transaction-scoped `SET LOCAL`.
3. **Pipelined Kafka + Idempotent Batch Persistence**: `publish_batch()` pipelines batches in one broker round-trip (`202 Accepted`), while `consumer_worker` micro-batches up to 1,000 events per transaction using `ON CONFLICT DO NOTHING RETURNING` so duplicate deliveries never double-count rollups.
4. **Separate Admin & Tenant Experiences**: 8 audited Admin pages (`/admin/*`) with safeguarded mutations (`confirm_slug` / `confirm_prefix`) and 6 Tenant pages (`/tenant/*`) with unit-compatible analytics and one-time API key secrets.

---

## Measured Numbers (50.1M Events · 8-Thread Laptop)

- **Dataset**: `50,128,100` persisted events across `30` tenants (`24` partitions, `23 GB` DB size, `19,110` daily rollup rows).
- **Mixed Concurrency Benchmark** (`32` writers × `32,000` events + `32` readers × `800` requests simultaneously): **`15.33s`** elapsed, **`2,087.1 events/sec`** accepted (`0` write errors), **`52.18 req/sec`** (`800/800` reads, `0` errors, avg `545.9ms`, `p95 1,570.8ms`, `p99 2,483.5ms`).
- **Single-Client Endpoint Latencies**: `/tenant/events` `12.4ms`, `/tenant/analytics` `24.3ms`, `/admin/events` `26.8ms`, `/admin/tenants` `35.9ms`, `/tenant/overview` `50.3ms`, `/admin/overview` `94.0ms`.
- **Tests**: `15/15` `pytest` tests passing (RBAC, cross-tenant tampering, real PostgreSQL RLS across 10 tables).
- **What Breaks First at 10×**: Single PostgreSQL primary write IOPS (`ingestion_records` + 7 indexes + rollups), single `meterflow-consumer` replica & hot-tenant Kafka partition skew, and 500M-row index/analytics scans—solved via PgBouncer, read replicas, multi-broker Kafka + consumer scaling, and streaming high-cardinality analytics to ClickHouse ([details](docs/scalability-analysis.md)).

---

## Documentation (`docs/`)

- [Architecture & Diagrams](docs/architecture.md) — System, auth, ingestion, DLQ, seeding, and simulation Mermaid diagrams + file map
- [Database Design](docs/database-design.md) — Partitioning, rollups, indexing, idempotency, RLS, retention, and storage trade-offs
- [Event Processing](docs/event-processing.md) — Kafka KRaft, producer/consumer batching, delivery semantics, and DLQ replay
- [Security & Multi-Tenancy](docs/security-and-tenancy.md) — JWT vs API-key auth, RBAC, RLS, pool isolation, and audit logging
- [Performance Report](docs/performance-report.md) — Hardware, methodology, `EXPLAIN ANALYZE` plans, and measured benchmarks
- [Scalability Analysis](docs/scalability-analysis.md) — Bottleneck analysis at 10× traffic, 500M events, and 10,000 tenants
- [Operational Runbook](docs/operational-runbook.md) — Start/stop, diagnostics, lag/DLQ recovery, partition maintenance, and backups
