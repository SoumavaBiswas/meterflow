# Security and Multi-Tenancy

MeterFlow enforces **defense-in-depth** tenant isolation across the authentication layer, FastAPI dependencies, SQLAlchemy queries, and PostgreSQL Row-Level Security (RLS). Frontend route guards improve UX only; **all authorization is enforced on the backend**.

---

## 1. Dashboard Authentication vs. Machine-to-Machine API Keys

| Dimension | Dashboard Authentication | Event Ingestion Authentication |
| --- | --- | --- |
| **Credential** | Email + `bcrypt`-hashed password -> HS256 JWT (`type: "dashboard_session"`) | `X-API-Key` header (`mf_live_...`, SHA-256 hashed in `api_keys`) |
| **Validator** | `get_current_user()` ([security.py](../backend/app/security.py)) | `authenticate_api_key()` ([security.py](../backend/app/security.py)) |
| **Allowed Endpoints** | `/api/v1/auth/me`, `/api/v1/auth/logout`, `/api/v1/tenant/*`, `/api/v1/admin/*` | `POST /api/v1/ingest/events` only |
| **Cross-Use Behavior** | Rejected with `401` on `/api/v1/ingest/events` | Rejected with `401` on all dashboard endpoints |

On every authenticated dashboard request, `get_current_user()` decodes the JWT, verifies `type == "dashboard_session"`, and reloads the `User` and `Tenant` rows inside an `auth_lookup` RLS session so disabled users (`is_active=false`) or archived tenants are rejected immediately.

---

## 2. Role-Based Access Control (RBAC)

Two mutually exclusive roles exist (`ck_users_role` + `ck_users_role_tenant_invariant`):
- **`platform_admin`** (`tenant_id IS NULL`):
  - Guarded by `require_platform_admin()`.
  - Authorized for `/api/v1/admin/*` (platform overview, tenant provisioning/plan management, cross-tenant usage & event inspection, system health, Kafka/DLQ monitoring & retry, Performance Lab, and admin API key governance).
  - Blocked from `/api/v1/tenant/*` (`403 Forbidden`) to keep role contexts distinct.
- **`tenant_user`** (`tenant_id IS NOT NULL`, exactly one tenant):
  - Guarded by `require_tenant_user()`.
  - Authorized solely for `/api/v1/tenant/*` scoped to their authenticated tenant.
  - Blocked (`403 Forbidden`) from all `/api/v1/admin/*` endpoints, including `/api/v1/admin/performance/run`, `/api/v1/admin/kafka`, `/api/v1/admin/system-health`, and `/api/v1/admin/tenants`.

---

## 3. Tenant Context Resolution & Cross-Tenant Prevention

Never trust client-supplied tenant identifiers as proof of authorization:
- **Session-Derived Tenancy**: Every `/api/v1/tenant/*` route derives `tenant_id` strictly from `user.tenant_id` loaded from the authenticated DB user.
- **Active Tampering Rejection**:
  - `require_tenant_user()` inspects `request.query_params.get("tenant_id")`, `request.headers.get("x-tenant-id")`, and `request.path_params.get("tenant_id")`. Any mismatch against `user.tenant_id` immediately raises `403 Forbidden`.
  - `assert_no_cross_tenant_body_override()` rejects JSON payloads (e.g., `POST /api/v1/tenant/api-keys`, `POST /api/v1/tenant/api-keys/{id}/revoke`) whose `tenant_id` field does not match `user.tenant_id` with `403 Forbidden`.
  - `ingest_events()` rejects batch or per-event `tenant_id` mismatches against the verified `ApiKey.tenant_id` with `403 Forbidden`.
  - Resource lookups by UUID (`GET /api/v1/tenant/events/{event_uuid}`, `POST /api/v1/tenant/api-keys/{key_id}/revoke`) filter by `tenant_id == user.tenant_id` AND run under tenant-scoped RLS, returning `404 Not Found` for resources owned by another tenant.

---

## 4. PostgreSQL Row-Level Security (RLS) & Connection-Pool Isolation

- **Non-Superuser App Role**: All application and consumer queries run as `meterflow_app` (`NOSUPERUSER NOCREATEDB NOCREATEROLE`), never `meterflow_owner`.
- **All 10 Protected Tables**: `tenants`, `users`, `usage_events` (propagated across all 24 partitions), `usage_hourly_rollups`, `usage_daily_rollups`, `ingestion_stage_rollups`, `ingestion_records`, `dlq_events`, `api_keys`, and `admin_audit_logs` all have `ENABLE ROW LEVEL SECURITY` and `FORCE ROW LEVEL SECURITY`.
- **Connection-Pool Isolation**: `open_rls_session(role, tenant_id)` in [database.py](../backend/app/database.py) calls:
  ```sql
  SELECT set_config('app.current_role', :role, true);
  SELECT set_config('app.current_tenant_id', :tenant_id, true);
  ```
  The third parameter (`is_local = true`) binds the GUC variables strictly to the current transaction (`SET LOCAL`), so values reset automatically on `COMMIT`/`ROLLBACK` and **cannot leak across pooled connections** in SQLAlchemy's `AsyncAdaptedQueuePool`.
- **Fail-Closed Guarantee**: Connecting as `meterflow_app` without setting `app.current_role`/`app.current_tenant_id` returns 0 rows on `SELECT` and raises `InsufficientPrivilegeError` on `INSERT`.

---

## 5. API Key Hashing, One-Time Display & Safeguards

- `generate_api_key_secret()` creates `mf_live_<32-byte urlsafe token>`, stores only `key_prefix` (first 16 chars) and `SHA-256(raw_secret)` in `api_keys.key_hash`.
- Plaintext secrets are returned **only once** in `ApiKeyCreatedResponse` upon creation (`201 Created`).
- `authenticate_api_key()` debounces `last_used_at` updates to once per 30s to avoid row-lock contention under concurrent ingestion, while `is_revoked` and `tenant.status == 'active'` are checked live on every request so revocation takes immediate effect (`401`).
- Safeguarded destructive actions:
  - Revoking an API key requires `confirm_prefix == api_key.key_prefix`.
  - Suspending or archiving a tenant requires `confirm_slug == tenant.slug`.

---

## 6. Administrative Audit Logging

- Every `platform_admin` read inspection (`view_platform_overview`, `list_tenants`, `inspect_tenant_usage`, `inspect_platform_events`, `inspect_system_health`, `inspect_kafka_monitoring`, `inspect_api_keys`, `list_users`) and mutation (`create_tenant`, `update_tenant`, `retry_dlq_event`, `run_performance_simulation`, `admin_create_api_key`, `admin_revoke_api_key`) writes an immutable record to `admin_audit_logs` with `admin_user_id`, `admin_email`, `action`, `resource_type`, `resource_id`, `target_tenant_id`, `details`, `ip_address`, and `created_at`.
- `admin_audit_logs` is protected by RLS allowing `platform_admin` only.

---

## 7. Security Tests & Known Limitations

- **Verified Automated Suite (15/15 passing)**:
  - [test_auth_rbac.py](../backend/tests/test_auth_rbac.py): Role routing, `401` unauthenticated, `403` cross-role, JWT vs. API-key separation, DB `CHECK` constraint enforcement.
  - [test_tenant_isolation.py](../backend/tests/test_tenant_isolation.py): Manipulated query params, `X-Tenant-ID` headers, URL resource UUIDs, request bodies, and strict response scoping.
  - [test_rls_postgres.py](../backend/tests/test_rls_postgres.py): Real PostgreSQL 16 verification under `meterflow_app` (`relrowsecurity` & `relforcerowsecurity` on all 10 tables, fail-closed unset context, raw SQL `SELECT`/`INSERT` isolation without `WHERE`).
  - [test_ingestion_and_api_keys.py](../backend/tests/test_ingestion_and_api_keys.py) & [test_admin_operations.py](../backend/tests/test_admin_operations.py): Key hashing, one-time secret, safeguard checks, and audit trail assertions.
- **Known Limitations**:
  - JWTs are stateless HS256 tokens (`480` min expiry) without a server-side token blocklist/refresh-token rotation (deactivating a user in DB blocks access immediately, but explicit logout relies on client token removal).
  - No rate limiting / WAF throttling is currently applied to `/api/v1/auth/login` or `/api/v1/ingest/events`.
