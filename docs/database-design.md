# Database Design

MeterFlow uses **PostgreSQL 16** as both its durable event store (via weekly range partitioning) and its analytical rollup engine, protected by **Row-Level Security (RLS)** enforced under the non-superuser role `meterflow_app`.

---

## 1. Entity Relationships

```mermaid
erDiagram
    TENANTS ||--o{ USERS : "employs (tenant_user)"
    TENANTS ||--o{ API_KEYS : "owns"
    TENANTS ||--o{ USAGE_EVENTS : "generates"
    TENANTS ||--o{ USAGE_HOURLY_ROLLUPS : "aggregates"
    TENANTS ||--o{ USAGE_DAILY_ROLLUPS : "aggregates"
    TENANTS ||--o{ INGESTION_RECORDS : "tracks"
    TENANTS ||--o{ INGESTION_STAGE_ROLLUPS : "counts"
    TENANTS ||--o{ DLQ_EVENTS : "fails_into"
    USERS ||--o{ ADMIN_AUDIT_LOGS : "audits"
    USERS ||--o{ API_KEYS : "creates_or_revokes"
```

---

## 2. Schema Design

| Table | Purpose | Partitioned / Sharded | RLS Enforced |
| --- | --- | --- | --- |
| `tenants` | Tenant organization, slug, plan (`free`/`starter`/`pro`/`enterprise`), status (`active`/`suspended`/`archived`), `monthly_quota_events` | Standard (`30` rows) | Yes (`ENABLE` + `FORCE`) |
| `users` | Dashboard identities (`platform_admin` with `tenant_id IS NULL`, `tenant_user` with `tenant_id IS NOT NULL`) | Standard (`31` rows) | Yes (`ENABLE` + `FORCE`) |
| `api_keys` | Machine-to-machine ingestion keys storing `key_prefix` + unique SHA-256 `key_hash` | Standard (`30` rows) | Yes (`ENABLE` + `FORCE`, `ingest_auth` SELECT-only) |
| `usage_events` | Immutable metered events (`id`, `occurred_at`, `tenant_id`, `event_id`, `event_type`, `quantity`, `unit`, `attributes` JSONB, `ingested_at`, `persisted_at`, `api_key_id`) | **Range-partitioned by `occurred_at`** (7-day UTC partitions + default) | Yes (`ENABLE` + `FORCE` on parent) |
| `usage_hourly_rollups` | Pre-aggregated hourly metrics `(tenant_id, bucket_hour, event_type, unit)` -> `event_count`, `total_quantity` | Composite PK (`455k+` rows) | Yes (`ENABLE` + `FORCE`) |
| `usage_daily_rollups` | Pre-aggregated daily metrics `(tenant_id, bucket_day, event_type, unit)` -> `event_count`, `total_quantity` | Composite PK (`19.1k` rows) | Yes (`ENABLE` + `FORCE`) |
| `ingestion_records` | Event pipeline stage log (`accepted_by_api` → `acked_by_kafka` → `persisted` / `failed` / `dead_lettered`) | Standard (`128k+` rows) | Yes (`ENABLE` + `FORCE`) |
| `ingestion_stage_rollups` | Sharded O(1) stage counters `(tenant_id, status, shard_id)` (`shard_id` in `0..15`) | 16 shards per `(tenant_id, status)` | Yes (`ENABLE` + `FORCE`) |
| `dlq_events` | Failed / dead-lettered event payloads, `error_reason`, `retry_count`, `resolved` | Standard | Yes (`ENABLE` + `FORCE`) |
| `admin_audit_logs` | Immutable trail of every admin inspection and mutation | Standard | Yes (`platform_admin` only) |
| `consumer_heartbeats` | Worker liveness, `processed_count`, `failed_count`, `last_heartbeat_at` | Standard | Internal monitoring |

Database-level invariants in `models.py`:
- `ck_users_role_tenant_invariant`: `(role = 'platform_admin' AND tenant_id IS NULL) OR (role = 'tenant_user' AND tenant_id IS NOT NULL)`
- `ck_tenants_plan`, `ck_tenants_status`, `ck_ingestion_records_status`

---

## 3. Partitioning Strategy

`usage_events` is declared with `PARTITION BY RANGE (occurred_at)`. `ensure_usage_event_partitions()` in `backend/app/database.py` creates deterministic Monday-aligned 7-day UTC partitions (`usage_events_w_YYYY_MM_DD`) from `days_back=105` through `days_forward=35`, plus `usage_events_default`.

**Why weekly range partitioning:**
1. **Bounded Working Set**: Active ingestion writes touch only the current week's partition (~3.1M rows) rather than a 50M-row monolithic heap and B-tree.
2. **Partition Pruning**: Tenant and admin time-range queries (`occurred_at >= start AND occurred_at <= end`) skip non-overlapping partitions entirely.
3. **Instant Retention & Maintenance**: Dropping an expired week is an O(1) metadata operation (`DROP TABLE usage_events_w_...`) instead of an expensive `DELETE` + `VACUUM` across 50M rows.
4. **PostgreSQL Constraint Rule**: On partitioned tables, every `PRIMARY KEY` and `UNIQUE` constraint must include the partition key (`occurred_at`), hence `PRIMARY KEY (id, occurred_at)` and `UNIQUE (tenant_id, event_id, occurred_at)`.

---

## 4. Indexing Decisions

On `usage_events` (propagated automatically to every partition):
- `PRIMARY KEY (id, occurred_at)`: Row identity across partitions.
- `uq_usage_events_tenant_event_id UNIQUE (tenant_id, event_id, occurred_at)`: Idempotent deduplication target for `ON CONFLICT DO NOTHING`.
- `ix_usage_events_occurred_desc (occurred_at DESC)`: Added after `EXPLAIN ANALYZE` revealed `GET /api/v1/admin/events` without a tenant filter was doing a 10.18s Parallel Seq Scan across all 50M rows. Reduced query time to **3.7 ms** via `Merge Append` backward index scan.
- `ix_usage_events_tenant_occurred (tenant_id, occurred_at)`: Fast per-tenant Event Explorer pagination (`0.66 ms` execution time).
- `ix_usage_events_tenant_type_occurred (tenant_id, event_type, occurred_at)`: Filtered tenant/admin event queries.
- `ix_usage_events_tenant_uuid (tenant_id, id)`: Fast single-event lookup (`GET /api/v1/tenant/events/{event_uuid}`).
- `ix_usage_events_persisted_at (persisted_at)`: Supports the 15-minute platform throughput window (`0.54 ms` execution time).
- `ix_usage_events_occurred_brin USING brin (occurred_at)`: Tiny block-range index for wide range scans.

On rollups and ingestion tables:
- `usage_hourly_rollups`: PK `(tenant_id, bucket_hour, event_type, unit)` + `(bucket_hour, tenant_id)`.
- `usage_daily_rollups`: PK `(tenant_id, bucket_day, event_type, unit)` + `(bucket_day, tenant_id)`.
- `ingestion_records`: `(tenant_id, accepted_at)`, `(tenant_id, status, accepted_at)`, `(tenant_id, event_id)`.

---

## 5. Idempotency Strategy

- `persist_events_batch()` in `backend/app/kafka_service.py` executes:
  `INSERT INTO usage_events ... ON CONFLICT ON CONSTRAINT uq_usage_events_tenant_event_id DO NOTHING RETURNING occurred_at, event_type, unit, quantity`.
- **Crucial detail**: Only the rows actually returned by `RETURNING` (newly inserted rows) are aggregated into `usage_hourly_rollups` and `usage_daily_rollups`. Re-delivered Kafka messages or retried batches with identical `(tenant_id, event_id, occurred_at)` are ignored by `ON CONFLICT DO NOTHING` and return 0 rows, preventing double-counting in rollups.
- Rollup upserts sort keys deterministically (`sorted(rollup_agg.items())`) before executing `INSERT ... ON CONFLICT DO UPDATE`, eliminating lock-ordering deadlocks under concurrent batch writers.

---

## 6. RLS Design

- Application connections authenticate as `meterflow_app` (`NOSUPERUSER NOCREATEDB NOCREATEROLE`), never `meterflow_owner`.
- Every application table has `ENABLE ROW LEVEL SECURITY` and `FORCE ROW LEVEL SECURITY`.
- Every transaction via `open_rls_session(role, tenant_id)` binds transaction-local settings using `set_config('app.current_role', :role, true)` and `set_config('app.current_tenant_id', :tenant_id, true)`.
- Fail-closed default: If session variables are unset (`''`), `USING` evaluates to false (`SELECT` returns 0 rows and `INSERT`/`UPDATE` raise `InsufficientPrivilegeError`).

---

## 7. Query Patterns

- **Overview, Daily Analytics, Top Tenants, Unfiltered Totals**: Read `usage_daily_rollups` (`19,110` rows at 50M scale) via subquery `HashAggregate` before joining `tenants`.
- **Hourly Analytics**: Read `usage_hourly_rollups` (`455,800` rows) scoped by `tenant_id` and `bucket_hour` range.
- **Pipeline Stage Counts**: Sum across the 16 shards of `ingestion_stage_rollups` (`O(80)` rows max per tenant).
- **Event Explorer Pages**: Read `usage_events` directly with `ORDER BY occurred_at DESC LIMIT page_size OFFSET ...`, hitting `ix_usage_events_occurred_desc` or `ix_usage_events_tenant_occurred`.

---

## 8. Retention Strategy & Storage Trade-Offs

- **Observed Storage Footprint (50,128,100 events)**: Total PostgreSQL database size is **23 GB** across 24 `usage_events` partitions (heap + 6 B-tree/unique indexes + 1 BRIN index + JSONB `attributes` + rollups).
- **Retention**: Old weekly partitions (`usage_events_w_YYYY_MM_DD`) can be detached (`ALTER TABLE usage_events DETACH PARTITION ... CONCURRENTLY`) and archived/dropped after retention windows (e.g., 90 days) while keeping compact `usage_daily_rollups` (~20 KB per tenant-year) indefinitely for historical billing/analytics.
- **Storage Trade-Offs**: Maintaining 6 B-tree indexes across 50M rows roughly doubles storage relative to heap alone (~11 GB heap vs. ~23 GB total), and keeping `ingestion_records` unpartitioned adds ~30–50 MB per 100k ingested events. In return, both tenant-scoped and cross-tenant recent queries execute in single-digit milliseconds, and rollups avoid full-table analytical scans.
