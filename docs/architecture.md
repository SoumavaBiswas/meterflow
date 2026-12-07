# MeterFlow System Architecture

This document illustrates the runtime architecture, security boundaries, data flows, repository layout, and requirement mapping of MeterFlow.

## 0. Repository Structure & Requirement Mapping

| Area | Implementation Location |
| --- | --- |
| **A. Auth & RBAC (`platform_admin`, `tenant_user`, `X-API-Key`)** | `backend/app/security.py`, `backend/app/routers/auth.py`, `backend/app/models.py`, `backend/app/routers/ingest.py` |
| **B. Admin Dashboard (8 Pages + Safeguards + Audit)** | `backend/app/routers/admin.py`, `backend/app/audit.py`, `frontend/src/components/AdminLayout.tsx`, `frontend/src/pages/admin/` |
| **C. Tenant Dashboard (6 Pages + Unit Analytics + Keys)** | `backend/app/routers/tenant.py`, `frontend/src/components/TenantLayout.tsx`, `frontend/src/pages/tenant/` |
| **D. Tenant Isolation & PostgreSQL RLS** | `backend/app/sql/init_roles.sql`, `backend/app/sql/rls_policies.sql`, `backend/app/database.py`, `backend/tests/` |
| **E. Frontend Role Routing & Seeds** | `frontend/src/App.tsx`, `frontend/src/context/AuthContext.tsx`, `backend/app/seed.py`, `backend/app/seed_50m.py` |
| **50M+ Scale, Kafka & Concurrency** | `backend/app/kafka_service.py`, `backend/app/consumer_worker.py`, `backend/app/benchmark_concurrency.py`, `docker-compose.yml` |

---

## 1. High-Level System Architecture

```mermaid
flowchart TB
    subgraph Clients["Clients & Producers"]
        AdminUI["Platform Admin Browser (/admin/*)"]
        TenantUI["Tenant User Browser (/tenant/*)"]
        M2M["Tenant Workloads (X-API-Key)"]
    end

    subgraph Edge["Frontend & API Layer"]
        Nginx["Nginx SPA Server (:3100)"]
        API["FastAPI + 4 Uvicorn Workers (:8100)"]
    end

    subgraph Streaming["Event Streaming (KRaft)"]
        KafkaEvents["Kafka Topic: meterflow.usage.events"]
        KafkaDLQ["Kafka Topic: meterflow.usage.dlq"]
        Consumer["Consumer Worker (meterflow-persister-group)"]
    end

    subgraph Storage["PostgreSQL 16 (RLS Enforced via meterflow_app)"]
        UsagePart["usage_events (Weekly Range Partitions)"]
        Rollups["usage_hourly_rollups & usage_daily_rollups"]
        StageRollups["ingestion_stage_rollups (16 Shards)"]
        IngRec["ingestion_records & dlq_events"]
        CoreTables["tenants, users, api_keys, admin_audit_logs"]
    end

    AdminUI --> Nginx
    TenantUI --> Nginx
    AdminUI -->|JWT Bearer| API
    TenantUI -->|JWT Bearer| API
    M2M -->|X-API-Key| API

    API -->|publish_batch| KafkaEvents
    API -->|IngestionRecord + Rollup Reads| Storage
    KafkaEvents -->|micro-batch getmany| Consumer
    Consumer -->|batch INSERT + Rollups| UsagePart
    Consumer -->|rollup upserts| Rollups
    Consumer -->|stage counters| StageRollups
    Consumer -->|faults| KafkaDLQ
    Consumer -->|DLQ rows| IngRec
```

---

## 2. Admin and Tenant Dashboard Architecture

```mermaid
flowchart LR
    Login["LoginPage (/login)"] --> AuthCtx["AuthContext (JWT + /api/v1/auth/me)"]
    AuthCtx -->|role == platform_admin| GuardAdmin["ProtectedRoute (platform_admin)"]
    AuthCtx -->|role == tenant_user| GuardTenant["ProtectedRoute (tenant_user)"]

    GuardAdmin --> AdminLayout["AdminLayout (Indigo Control Plane)"]
    AdminLayout --> A1["Platform Overview (/admin)"]
    AdminLayout --> A2["Tenant Management (/admin/tenants)"]
    AdminLayout --> A3["Tenant Usage Explorer (/admin/usage)"]
    AdminLayout --> A4["Platform Event Explorer (/admin/events)"]
    AdminLayout --> A5["System Health (/admin/health)"]
    AdminLayout --> A6["Kafka & Consumers (/admin/kafka)"]
    AdminLayout --> A7["Performance Lab (/admin/performance)"]
    AdminLayout --> A8["API Key / Tenant Admin (/admin/api-keys)"]

    GuardTenant --> TenantLayout["TenantLayout (Emerald Workspace)"]
    TenantLayout --> T1["Tenant Overview (/tenant)"]
    TenantLayout --> T2["Usage Analytics (/tenant/analytics)"]
    TenantLayout --> T3["Event Explorer (/tenant/events)"]
    TenantLayout --> T4["Ingestion Activity (/tenant/ingestion)"]
    TenantLayout --> T5["API Key Management (/tenant/api-keys)"]
    TenantLayout --> T6["Account / Plan Info (/tenant/account)"]
```

---

## 3. Authentication and Role Routing

```mermaid
sequenceDiagram
    actor User
    participant UI as React Frontend
    participant Auth as POST /api/v1/auth/login
    participant DB as PostgreSQL (auth_lookup RLS)

    User->>UI: Submit email + password
    UI->>Auth: POST /api/v1/auth/login
    Auth->>DB: SET LOCAL app.current_role = 'auth_lookup'
    DB-->>Auth: User row + Tenant row
    Auth->>Auth: bcrypt verify_password()
    Auth->>Auth: Check user.is_active & tenant.status != archived
    Auth->>Auth: Issue HS256 JWT (type=dashboard_session, role, tenant_id)
    Auth-->>UI: 200 OK {access_token, user}
    alt user.role == platform_admin
        UI-->>User: Redirect to /admin
    else user.role == tenant_user
        UI-->>User: Redirect to /tenant (Tenant Context Locked)
    end
```

---

## 4. Single Event Ingestion Sequence

```mermaid
sequenceDiagram
    participant Client as Tenant Service
    participant API as POST /api/v1/ingest/events
    participant DB as PostgreSQL (meterflow_app)
    participant Kafka as Kafka (meterflow.usage.events)
    participant Worker as Consumer Worker

    Client->>API: X-API-Key + event payload
    API->>DB: SET LOCAL app.current_role = 'ingest_auth'
    DB-->>API: ApiKey (SHA-256 match, not revoked) + active Tenant
    API->>API: Reject 403 if payload.tenant_id mismatches key
    API->>Kafka: publish_batch([event]) partitioned by tenant_id
    Kafka-->>API: topic, partition, offset
    API->>DB: SET LOCAL ingest_worker + tenant_id -> INSERT ingestion_records (acked_by_kafka)
    API-->>Client: 202 Accepted

    Worker->>Kafka: getmany() micro-batch
    Worker->>DB: SET LOCAL ingest_worker + tenant_id -> INSERT usage_events ON CONFLICT DO NOTHING
    Worker->>DB: Upsert usage_hourly_rollups & usage_daily_rollups
    Worker->>DB: UPDATE ingestion_records = 'persisted' + increment ingestion_stage_rollups
```

---

## 5. Batch Ingestion Pipeline

```mermaid
flowchart LR
    Req["POST /api/v1/ingest/events (1..500 events)"] --> KeyCheck["Verify X-API-Key + Cross-Tenant Payload Check"]
    KeyCheck --> KafkaCheck{"KAFKA_ENABLED?"}
    KafkaCheck -->|true| PipelinedSend["kafka_service.publish_batch() (1 broker round-trip)"]
    PipelinedSend --> BulkIngest["Single Core pg_insert(IngestionRecord) + Sharded Stage Rollup"]
    BulkIngest --> Resp202["Return 202 Accepted (accepted, acked_by_kafka, failed)"]
    KafkaCheck -->|false| DirectAccept["Insert IngestionRecord (accepted_by_api)"]
    DirectAccept --> DirectPersist["persist_events_batch() -> usage_events + rollups"]
    DirectPersist --> RespDirect["Return 202 Accepted (persisted, failed)"]
```

---

## 6. Kafka Consumer Processing

```mermaid
flowchart TD
    Poll["consumer.getmany(timeout_ms=50, max_records=1000)"] --> HasMsgs{"Payloads received?"}
    HasMsgs -->|No| HeartbeatCheck{"5s elapsed?"}
    HasMsgs -->|Yes| GroupTenant["Group payloads by sorted tenant_id"]
    GroupTenant --> SplitValid{"_inject_failure?"}
    SplitValid -->|Valid| InsertEvents["INSERT INTO usage_events ... ON CONFLICT DO NOTHING RETURNING ..."]
    InsertEvents --> UpsertHourly["Upsert usage_hourly_rollups (sorted keys)"]
    UpsertHourly --> UpsertDaily["Upsert usage_daily_rollups (sorted keys)"]
    UpsertDaily --> MarkPersisted["UPDATE ingestion_records = 'persisted' + sharded stage rollup"]
    SplitValid -->|Failure| MarkDLQ["UPDATE ingestion_records = 'dead_lettered' + INSERT dlq_events"]
    MarkPersisted --> HeartbeatCheck
    MarkDLQ --> HeartbeatCheck
    HeartbeatCheck -->|Yes| WriteHB["Upsert consumer_heartbeats (platform_admin RLS)"]
    HeartbeatCheck -->|No| Poll
    WriteHB --> Poll
```

---

## 7. Retry and DLQ Flow

```mermaid
flowchart LR
    IngFail["Kafka Publish Error"] --> RecFailed["ingestion_records.status = 'failed'"]
    ProcFail["Consumer Validation / DB Error"] --> RecDLQ["ingestion_records.status = 'dead_lettered'"]
    RecFailed --> DLQTable["Insert into dlq_events (resolved=false)"]
    RecDLQ --> DLQTable
    DLQTable --> AdminUI["Admin Kafka Monitoring UI (/admin/kafka)"]
    AdminUI -->|Click Retry| RetryAPI["POST /api/v1/admin/kafka/dlq/{dlq_id}/retry"]
    RetryAPI --> Audit["Record admin_audit_logs (retry_dlq_event)"]
    Audit --> MarkResolved["Increment retry_count, set resolved=true"]
    MarkResolved --> Reprocess["persist_or_dlq_event() -> usage_events + rollups"]
```

---

## 8. Tenant Authentication and PostgreSQL RLS

```mermaid
flowchart TD
    Req["HTTP Request + Authorization: Bearer JWT"] --> Decode["decode_access_token() (HS256 + type=dashboard_session)"]
    Decode --> Lookup["auth_lookup session -> Load fresh User & Tenant from DB"]
    Lookup --> RoleGuard{"require_tenant_user()"}
    RoleGuard -->|role != tenant_user| Deny403["403 Forbidden"]
    RoleGuard -->|query/header tenant_id != session| Deny403
    RoleGuard -->|Valid| OpenTx["open_rls_session(role='tenant_user', tenant_id=user.tenant_id)"]
    OpenTx --> SetLocal["SET LOCAL app.current_role='tenant_user'; SET LOCAL app.current_tenant_id='<uuid>'"]
    SetLocal --> AppQuery["SQLAlchemy query with .where(tenant_id == user.tenant_id)"]
    AppQuery --> PGPolicy["PostgreSQL RLS Policy (meterflow_app non-superuser) filters & checks every row"]
```

---

## 9. Usage Query Flow (Fast Rollups vs. Partitioned Detail)

```mermaid
flowchart LR
    TenantReq["Tenant / Admin Analytics or Overview Request"] --> QueryType{"Endpoint Type"}
    QueryType -->|Overview / Daily Analytics / Unfiltered Totals| DailyRollup["Query usage_daily_rollups (19k rows, <25ms)"]
    QueryType -->|Hourly Analytics| HourlyRollup["Query usage_hourly_rollups (455k rows)"]
    QueryType -->|Pipeline Funnel Counts| StageRollup["Query ingestion_stage_rollups (16 shards, <1ms)"]
    QueryType -->|Event Explorer Page 1..N| PartEvents["Query usage_events via ix_usage_events_occurred_desc or (tenant_id, occurred_at)"]
```

---

## 10. Historical Seeding (`seed_50m.py`)

```mermaid
flowchart TD
    S1["1. init_schema_and_rls() (Create partitioned usage_events + 16+ weekly partitions)"] --> S2["2. Seed 30 tenants, 1 admin, 30 tenant users, 30 API keys, sample DLQ/inflight records"]
    S2 --> S3["3. Drop usage_events PK, UNIQUE constraint, and secondary indexes"]
    S3 --> S4["4. 6 parallel asyncpg workers INSERT 50,000,000 rows via generate_series() per partition"]
    S4 --> S5["5. Rebuild PK, uq_usage_events_tenant_event_id, and 6 indexes (maintenance_work_mem=512MB)"]
    S5 --> S6["6. Aggregate usage_hourly_rollups -> usage_daily_rollups -> ingestion_stage_rollups -> ANALYZE"]
```

---

## 11. Live Simulation (`Performance Lab`)

```mermaid
sequenceDiagram
    actor Admin as Platform Admin
    participant UI as Performance Lab (/admin/performance)
    participant API as POST /api/v1/admin/performance/run
    participant DB as PostgreSQL (platform_admin)
    participant Kafka as Kafka (meterflow.usage.events)
    participant Worker as Consumer Worker

    Admin->>UI: Configure target tenant, event_count, batch_size, failure_rate
    UI->>API: POST /api/v1/admin/performance/run (Admin JWT)
    API->>API: require_platform_admin() (403 for tenant_user)
    API->>DB: record_admin_audit(action='run_performance_simulation')
    loop Every batch_size chunk
        alt KAFKA_ENABLED and connected
            API->>Kafka: publish_batch(chunk)
        else Direct Postgres fallback
            API->>DB: persist_events_batch(chunk)
        end
    end
    API-->>UI: 200 OK {run_id, throughput_eps, avg_latency_ms, p95_latency_ms, mode}
    Kafka->>Worker: Consume synthetic events -> persist to usage_events + rollups
```
