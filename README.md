# MeterFlow — Multi-Tenant Usage Metering & Event Ingestion Platform

**MeterFlow** is a fictional usage-metering and event ingestion platform built to demonstrate production-grade multi-tenant event ingestion, Kafka stream processing, PostgreSQL partitioning and Row-Level Security (RLS), role-based access control (RBAC), and high-volume analytics at **50M+ persisted events**.

---

## Quick Summary (Setup · Key Decisions · Measured Numbers)

### One-Command Local Startup
```bash
docker compose up --build -d
```
- Starts **PostgreSQL 16** (`:5435`), **Apache Kafka KRaft** (`:9094`), **FastAPI Backend** (`:8100`, 4 workers), **Kafka Consumer Worker**, and **React Frontend** (`:3100`).
- On an empty database in `APP_ENV=development`, the backend automatically seeds demo tenants, users, and sample events on startup (see [Demo Accounts](#local-development-demo-accounts-app_envdevelopment-only)).
- To load the full **50,000,000+ event** dataset across 30 tenants, run `backend/.venv/bin/python -m app.seed_50m` (details below).

### Key Decisions
1. **Partitioned Storage + Dual Rollups**: `usage_events` is range-partitioned weekly (`RANGE (occurred_at)`) with `ix_usage_events_occurred_desc` for fast paging, backed by atomic `usage_hourly_rollups`, `usage_daily_rollups` (`19.1k` rows vs `50.1M` raw events), and 16-shard `ingestion_stage_rollups`.
2. **Defense-in-Depth Multi-Tenancy**: Separate JWT (`dashboard_session`) vs `X-API-Key` (SHA-256 hashed) auth, session-derived `tenant_id` with `403` tampering rejection, and PostgreSQL RLS (`ENABLE` + `FORCE`) enforced under non-superuser `meterflow_app` via transaction-scoped `SET LOCAL`.
3. **Pipelined Kafka + Micro-Batch Consumer**: `publish_batch()` queues batches in one broker round-trip (`202 Accepted`), while `consumer_worker` micro-batches up to 1,000 events per transaction with `ON CONFLICT DO NOTHING RETURNING` deduplication.

### Measured Numbers (50,128,100 Persisted Events · 8-Thread Laptop)
- **32-Writer / 32-Reader Mixed Benchmark** (`32,000` events + `800` concurrent reads): **`15.33s` total**, **`2,087.1 events/sec`** accepted (`0` write errors), **`52.18 req/sec`** (`800/800` reads, `0` read errors, avg `545.9ms`, p95 `1,570.8ms`, p99 `2,483.5ms`).
- **Single-Client Endpoint Latencies**: `/tenant/events` `12.4ms`, `/tenant/analytics` `24.3ms`, `/admin/events` `26.8ms`, `/admin/tenants` `35.9ms`, `/tenant/overview` `50.3ms`, `/admin/overview` `94.0ms`.
- **10× Scale Analysis**: Full bottleneck & scaling roadmap in [docs/scalability-analysis.md](docs/scalability-analysis.md).

---

## Why This Domain & What Problem It Solves

Modern API, AI, and cloud-infrastructure SaaS providers bill and enforce quotas based on high-frequency usage signals (`api.request`, `llm.tokens`, `compute.gpu_seconds`, `storage.gb_hours`, `webhook.delivery`, `vector.queries`). Building a metering platform exercises the hardest real-world engineering trade-offs in one coherent system:

1. **Strict Multi-Tenant Isolation**: Tenants must never read, modify, or infer another tenant's usage data, API keys, or failures—even if URL parameters, headers, query parameters, or JSON request bodies are tampered with.
2. **Dual Authentication Boundaries**: Machine-to-machine event ingestion uses tenant-scoped API keys (`X-API-Key`), whereas human dashboard sessions use role-verified JWT authentication.
3. **High-Throughput Ingestion vs. Fast Analytics**: Ingestion bursts must be accepted quickly with durable delivery tracking (`accepted_by_api` → `acked_by_kafka` → `persisted` | `failed`/`dead_lettered`) while dashboard reads remain sub-100ms across 50M+ historical events.
4. **Auditable Platform Governance**: Platform administrators need cross-tenant observability, tenant lifecycle safeguards, Kafka/DLQ recovery, and load simulation—with every inspection and mutation recorded in an immutable audit trail.

---

## Original Requirements & Implementation Mapping

| Requirement Area | Implementation Location |
| --- | --- |
| **A. Authentication & RBAC (`platform_admin`, `tenant_user`, separate API-key auth)** | [backend/app/security.py](backend/app/security.py), [backend/app/routers/auth.py](backend/app/routers/auth.py), [backend/app/models.py](backend/app/models.py) (`ck_users_role_tenant_invariant`), [backend/app/routers/ingest.py](backend/app/routers/ingest.py) |
| **B. Admin Dashboard (8 Pages + Safeguards + Audit Logs)** | Backend: [backend/app/routers/admin.py](backend/app/routers/admin.py), [backend/app/audit.py](backend/app/audit.py); Frontend: [frontend/src/components/AdminLayout.tsx](frontend/src/components/AdminLayout.tsx), [frontend/src/pages/admin/](frontend/src/pages/admin/) |
| **C. Tenant Dashboard (6 Pages + Unit-Compatible Analytics + 4-Stage Pipeline + One-Time API Keys)** | Backend: [backend/app/routers/tenant.py](backend/app/routers/tenant.py); Frontend: [frontend/src/components/TenantLayout.tsx](frontend/src/components/TenantLayout.tsx), [frontend/src/pages/tenant/](frontend/src/pages/tenant/) |
| **D. Strict Tenant Isolation & PostgreSQL RLS + Cross-Tenant Tests** | [backend/app/sql/init_roles.sql](backend/app/sql/init_roles.sql), [backend/app/sql/rls_policies.sql](backend/app/sql/rls_policies.sql), [backend/app/database.py](backend/app/database.py), [backend/tests/](backend/tests/) |
| **E. Role-Based Frontend Routing & Demo Seed** | [frontend/src/App.tsx](frontend/src/App.tsx), [frontend/src/context/AuthContext.tsx](frontend/src/context/AuthContext.tsx), [frontend/src/components/ProtectedRoute.tsx](frontend/src/components/ProtectedRoute.tsx), [backend/app/seed.py](backend/app/seed.py), [backend/app/seed_50m.py](backend/app/seed_50m.py) |
| **50M+ Dataset & Concurrent Read/Write Scale** | Partitioned `usage_events`, `usage_hourly_rollups`, `usage_daily_rollups`, sharded `ingestion_stage_rollups`, [backend/app/kafka_service.py](backend/app/kafka_service.py), [backend/app/consumer_worker.py](backend/app/consumer_worker.py), [backend/app/benchmark_concurrency.py](backend/app/benchmark_concurrency.py) |

---

## Technology Stack

- **Backend API**: Python 3.12, FastAPI 0.115, Uvicorn (4 workers), Pydantic v2, SQLAlchemy 2.0 (async), `asyncpg`
- **Messaging & Streaming**: Apache Kafka 3.8.1 (KRaft mode, `aiokafka` producer & micro-batch consumer)
- **Database**: PostgreSQL 16 (range partitioning, Row-Level Security, JSONB, BRIN + composite B-tree indexes)
- **Auth & Security**: PyJWT (HS256 dashboard sessions), `bcrypt` password hashing, SHA-256 API key hashing
- **Frontend**: React 18, TypeScript, Vite 6, Tailwind CSS v4, React Router v7, Lucide Icons, Nginx
- **Testing & Tooling**: `pytest`, `pytest-asyncio`, `httpx` (`ASGITransport` + live stress client), Docker Compose v5

---

## High-Level Architecture

- **Dashboard Users** authenticate via `/api/v1/auth/login` and receive a role-bound JWT (`platform_admin` or `tenant_user`).
- **Tenant Workloads** ingest events via `POST /api/v1/ingest/events` using `X-API-Key`.
- **FastAPI Backend (4 workers)** validates auth, derives `tenant_id` solely from the verified session/key, pipelines batches to Kafka (`meterflow.usage.events`), and records `ingestion_records`.
- **Kafka Consumer Worker (`meterflow-consumer`)** micro-batches up to 1,000 events per transaction into partitioned `usage_events` and updates `usage_hourly_rollups`, `usage_daily_rollups`, and `ingestion_stage_rollups`, routing failures to `dlq_events` / `meterflow.usage.dlq`.
- **PostgreSQL 16** enforces RLS on all 10 tenant/audit tables via the non-superuser `meterflow_app` role.

Detailed diagrams are in [docs/architecture.md](docs/architecture.md).

---

## Admin and Tenant Experiences

### Platform Admin Experience (`/admin/*`)
1. **Platform Overview** (`/admin`) — Total/active tenants, persisted events, 15m throughput, Kafka lag, consumer health, DB size, DLQ counts, top tenants, plan & event-type distributions.
2. **Tenant Management** (`/admin/tenants`) — Search, create tenants, change plans/quotas, safeguarded suspend/archive requiring typed `confirm_slug`.
3. **Tenant Usage Explorer** (`/admin/usage`) — Audited cross-tenant analytics with event-type filters and unit-compatible breakdowns.
4. **Platform Event Explorer** (`/admin/events`) — Audited cross-tenant event stream with JSON attribute inspector.
5. **System Health** (`/admin/health`) — Live `pg_database_size`, active connections, `pg_class` RLS verification across 10 tables, pipeline counts, and `admin_audit_logs`.
6. **Kafka & Consumer Monitoring** (`/admin/kafka`) — Broker reachability, partition lag, worker heartbeats, and DLQ inspection/retry.
7. **Performance Lab** (`/admin/performance`) — Admin-only synthetic ingestion burst generator with configurable event count, batch size, and fault injection rate.
8. **API Key / Tenant Administration** (`/admin/api-keys`) — Cross-tenant API key governance, safeguarded revocation (`confirm_prefix`), and user-role directory.

### Tenant User Experience (`/tenant/*`)
1. **Tenant Overview** (`/tenant`) — Total events, quota consumption bar, usage by event type, 14-day trend, recent events, recent failures, and ingestion pipeline summary.
2. **Usage Analytics** (`/tenant/analytics`) — Date-range & event-type filters, hourly/daily toggle, event count vs. total quantity, grouped strictly by compatible units.
3. **Event Explorer** (`/tenant/events`) — Paginated event list with type/time filters, JSON attributes, and `occurred_at` / `ingested_at` / `persisted_at` timestamps.
4. **Ingestion Activity** (`/tenant/ingestion`) — Clear 4-stage pipeline funnel (`accepted_by_api`, `acked_by_kafka`, `persisted`, `failed` / `dead_lettered`) and delivery log.
5. **API Key Management** (`/tenant/api-keys`) — Create keys (secret revealed once), view prefixes/last-used, safeguarded revocation (`confirm_prefix`).
6. **Account / Plan Information** (`/tenant/account`) — Tenant profile, plan quota utilization, and active user context.

---

## Authentication & RBAC Model

- **Roles**: `platform_admin` (`tenant_id IS NULL`) and `tenant_user` (`tenant_id IS NOT NULL`), enforced by PostgreSQL `CHECK` constraint `ck_users_role_tenant_invariant`.
- **Dashboard JWT vs. API Keys**: `get_current_user` rejects API keys and requires `type == "dashboard_session"`; `authenticate_api_key` rejects JWTs and verifies SHA-256 hashes of `mf_live_*` keys.
- **Session-Derived Tenancy**: Tenant routes derive `tenant_id` solely from the verified DB user; mismatched `tenant_id` in query parameters, `X-Tenant-ID` headers, or JSON request bodies returns `403 Forbidden`.

See [docs/security-and-tenancy.md](docs/security-and-tenancy.md).

---

## Repository Structure

```text
meterflow/
├── docker-compose.yml              # PostgreSQL 16 (tuned), Kafka (KRaft), backend, consumer, frontend
├── .env.example                    # Local environment configuration template
├── README.md                       # Primary documentation entry point
├── docs/
│   ├── architecture.md             # 11 Mermaid system & sequence diagrams
│   ├── database-design.md          # Partitioning, rollups, indexes, RLS, retention
│   ├── event-processing.md         # Kafka KRaft, producer/consumer, delivery & DLQ semantics
│   ├── security-and-tenancy.md     # Auth, RBAC, RLS, pool isolation, audit logging
│   ├── performance-report.md       # Hardware, methodology, and measured benchmarks
│   ├── scalability-analysis.md     # 10x scale / 500M events / 10k tenants bottleneck analysis
│   └── operational-runbook.md      # Start/stop, diagnostics, DLQ replay, partitions, backup
├── backend/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── pytest.ini
│   ├── app/
│   │   ├── main.py                 # FastAPI app + lifespan
│   │   ├── config.py               # Pydantic settings & plan quotas
│   │   ├── database.py             # Engines, pool tuning, advisory-locked init, RLS context
│   │   ├── models.py               # ORM models (partitioned UsageEvent, rollups, RBAC, audit)
│   │   ├── schemas.py              # Request/response contracts
│   │   ├── security.py             # JWT, bcrypt, SHA-256 API keys, RBAC guards
│   │   ├── audit.py                # Immutable admin audit logger
│   │   ├── kafka_service.py        # Pipelined producer, lag cache, batch persistence + rollups
│   │   ├── consumer_worker.py      # Micro-batch Kafka consumer -> PostgreSQL + DLQ
│   │   ├── seed.py                 # Lightweight local-dev seed (3 tenants)
│   │   ├── seed_50m.py             # Parallel 50M+ row partitioned seeder (30 tenants)
│   │   ├── benchmark_concurrency.py# Mixed 32-writer / 32-reader stress benchmark
│   │   └── routers/                # auth.py, ingest.py, tenant.py, admin.py
│   └── tests/                      # RBAC, cross-tenant tampering, real Postgres RLS, ingestion
└── frontend/
    ├── Dockerfile
    ├── nginx.conf
    ├── package.json
    └── src/
        ├── App.tsx                 # Role-based routing
        ├── api/client.ts           # Typed fetch wrapper
        ├── context/AuthContext.tsx # Session & role state
        ├── components/             # AdminLayout, TenantLayout, ProtectedRoute, Charts, ConfirmModal
        └── pages/                  # login, 8 admin pages, 6 tenant pages
```

---

## Important Engineering Decisions

1. **Multi-Tenant Isolation (Defense-in-Depth)**: Application-layer RBAC + session-derived `WHERE tenant_id = ...` filters + PostgreSQL RLS (`FORCE ROW LEVEL SECURITY`) under non-superuser `meterflow_app` using transaction-local `set_config('app.current_*', ..., true)` so pooled connections never leak tenant state.
2. **PostgreSQL Partitioning & Indexing**: `usage_events` is range-partitioned weekly (`RANGE (occurred_at)`), with `ix_usage_events_occurred_desc` for fast cross-tenant chronological paging, `(tenant_id, occurred_at)` for tenant paging, `BRIN(occurred_at)`, and `persisted_at` for throughput windows.
3. **Multi-Tier Pre-Aggregated Rollups**: `usage_hourly_rollups` and `usage_daily_rollups` (plus 16-shard `ingestion_stage_rollups`) are maintained atomically in `persist_events_batch()` in deterministic sorted key order, preventing `50M`-row `COUNT(*)` / `GROUP BY` scans and eliminating lock-ordering deadlocks.
4. **Kafka Architecture & Delivery Semantics**: Pipelined `publish_batch()` for single-round-trip API acceptance (`202 Accepted`), micro-batch consumer (`getmany(max_records=1000)`), at-least-once Kafka delivery paired with idempotent PostgreSQL `ON CONFLICT DO NOTHING` deduplication, and DLQ routing for poison events.

---

## Local Setup, Service URLs & Demo Accounts

### 1. Environment & Stack Startup
```bash
cp .env.example .env
docker compose up --build -d
```

### Service URLs and Ports
| Service | URL / Address | Notes |
| --- | --- | --- |
| Frontend (Docker Nginx) | `http://localhost:3100` | Production-built React SPA |
| Frontend (Vite Dev) | `http://localhost:5173` | Run via `cd frontend && npm run dev` |
| Backend API & OpenAPI Docs | `http://localhost:8100` (`/docs`) | FastAPI + 4 Uvicorn workers |
| PostgreSQL 16 | `localhost:5435` | DB `meterflow`, app role `meterflow_app` |
| Kafka (KRaft External) | `localhost:9094` | Topic `meterflow.usage.events` |

### Local Development Demo Accounts (`APP_ENV=development` only)
> Seeded for local development only; never use in production.

| Role | Email | Password | Tenant | Plan |
| --- | --- | --- | --- | --- |
| `platform_admin` | `admin@meterflow.local` | `Admin!MeterFlow2026` | Platform-wide | — |
| `tenant_user` | `alice@acme.local` | `Tenant!MeterFlow2026` | Acme Cloud (`acme-cloud`) | Enterprise |
| `tenant_user` | `bob@nova.local` | `Tenant!MeterFlow2026` | Nova AI (`nova-ai`) | Pro |
| `tenant_user` | `carol@helios.local` | `Tenant!MeterFlow2026` | Helios Robotics (`helios-robotics`) | Starter |

---

## Operational Workflows

### Historical Seeding (50M+ Events)
```bash
cd backend
KAFKA_ENABLED=false .venv/bin/python -m app.seed_50m --total-events 50000000 --workers 6 --chunk-size 500000
```
*(For a lightweight 3-tenant dev seed, run `KAFKA_ENABLED=false .venv/bin/python -m app.seed`. Note: both seeds create 1 sample unresolved DLQ item per tenant for DLQ UI testing: `"Schema validation failed: negative quantity not permitted"`.)*

### Live Simulation (Performance Lab)
Sign in as `admin@meterflow.local` → navigate to **Performance Lab** (`/admin/performance`), or call:
```bash
curl -X POST http://127.0.0.1:8100/api/v1/admin/performance/run \
  -H "Authorization: Bearer <ADMIN_JWT>" \
  -H "Content-Type: application/json" \
  -d '{"event_count": 100, "batch_size": 25, "failure_rate": 0.0}'
```

### Concurrency Benchmark
```bash
cd backend
.venv/bin/python -m app.benchmark_concurrency \
  --base-url http://127.0.0.1:8100 \
  --write-workers 32 --read-workers 32 \
  --batches-per-writer 20 --events-per-batch 50 --reads-per-reader 25
```

### Automated Tests (Isolated Test Database)
> **Important:** `pytest` truncates tables in its target database. Always run against an isolated `meterflow_test` database to preserve the 50M-row `meterflow` dataset.
```bash
docker exec meterflow-postgres psql -U meterflow_owner -d postgres -c "CREATE DATABASE meterflow_test OWNER meterflow_owner;"
cd backend
DATABASE_URL="postgresql+asyncpg://meterflow_app:dev_app_password_change_me@localhost:5435/meterflow_test" \
ADMIN_MIGRATION_DATABASE_URL="postgresql+asyncpg://meterflow_owner:dev_owner_password_change_me@localhost:5435/meterflow_test" \
.venv/bin/pytest -v
```
All **15/15** tests pass (covering RBAC, cross-tenant tampering across query/header/path/body, real PostgreSQL RLS on all 10 tables, API-key hashing/revocation, and audit logging). Frontend production build (`cd frontend && npm run build`) also passes cleanly.

---

## Actual Observed Performance Numbers (50.1M Persisted Events)

Measured on an 8-thread Intel Core i5-10310U laptop running Docker Compose (`postgres`, `kafka`, `backend` 4 workers, `consumer`, `frontend`):
- **Dataset**: `50,128,100` persisted events (`23 GB` DB size, `24` `usage_events` partitions, `455,800` hourly rollup rows, `19,110` daily rollup rows, `30` tenants).
- **Mixed 32-Writer / 32-Reader Benchmark** (`32,000` events + `800` read requests):
  - **Before optimization**: `178.95s` elapsed, `178.8 events/sec` accepted, `32` read errors (`768/800`), read `p95 = 5,040ms` / `p99 = 10,446ms`.
  - **After optimization**: **`15.33s`** elapsed (**11.7× faster**), **`2,087.1 events/sec`** API acceptance (`0` write errors), **`800/800`** reads succeeded (**`52.18 req/sec`**, `0` read errors, avg `545.9ms`, `p50 399.4ms`, `p95 1,570.8ms`, `p99 2,483.5ms`).
- **Single-Client Endpoint Latencies (5-run avg on 50.1M DB)**: `/tenant/events` `12.4ms`, `/tenant/analytics` `24.3ms`, `/admin/events` `26.8ms`, `/admin/tenants` `35.9ms`, `/tenant/overview` `50.3ms`, `/admin/overview` `94.0ms`.

Full methodology and metrics are in [docs/performance-report.md](docs/performance-report.md).

---

## Known Limitations & Future Improvements

- **Known Limitations**:
  - Kafka topic `meterflow.usage.events` currently runs with `1` partition and replication factor `1` (single-broker KRaft dev setup), limiting consumer parallelism to 1 active worker.
  - Offset-based pagination (`OFFSET` + `LIMIT`) slows down at very deep page offsets; keyset cursor pagination is not yet exposed.
  - `ingestion_records` is unpartitioned and stores per-event delivery state; at sustained high volume it grows unbounded without retention pruning.
  - No refresh-token rotation or automated partition-creation cron job yet (partitions are created for `[-105d, +35d]` on startup).
- **Next Improvements with More Time**:
  - Increase Kafka topic partitions (`12–32`) and run a horizontal pool of `meterflow-consumer` workers.
  - Partition `ingestion_records` by `accepted_at` with automated retention/archival and switch Event Explorer to keyset pagination.
  - Offload `admin_overview` and historical analytics to PostgreSQL read replicas (or ClickHouse for multi-billion-row arbitrary scans) and add PgBouncer in transaction-pooling mode (preserving `SET LOCAL` transaction-scoped RLS).
