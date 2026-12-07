# MeterFlow — Multi-Tenant Usage Metering & Event Ingestion Platform

MeterFlow is a multi-tenant usage metering and event ingestion platform built with **FastAPI**, **PostgreSQL 16 (with Row-Level Security)**, **Apache Kafka (KRaft)**, and **React + TypeScript + Tailwind CSS**.

## Key Architecture & Security Highlights

- **Strict Role-Based Access Control (RBAC)**:
  - `platform_admin`: Platform-wide operational, tenant management, Kafka/DB health, and Performance Lab access. Every admin inspection and mutation is recorded in `admin_audit_logs`.
  - `tenant_user`: Strictly bound to exactly one tenant (`users` table `CHECK` constraint enforces `role = 'tenant_user' => tenant_id IS NOT NULL` and `role = 'platform_admin' => tenant_id IS NULL`).
- **Separate Auth Paths**:
  - **Dashboard Sessions**: JWT bearer tokens (`POST /api/v1/auth/login`), rejected on machine-to-machine ingestion endpoints.
  - **Machine-to-Machine Event Ingestion**: `X-API-Key` header (`POST /api/v1/ingest/events`), rejected on dashboard endpoints. Only SHA-256 key hashes are stored in PostgreSQL; newly created keys reveal the secret once.
- **Defense-in-Depth Tenant Isolation + PostgreSQL RLS**:
  - Tenant context is derived exclusively from the authenticated session (or verified API key). Supplying a mismatched `tenant_id` in query parameters, headers (`X-Tenant-ID`), or request bodies is rejected with `403 Forbidden`.
  - Application queries run under the non-superuser PostgreSQL role `meterflow_app` with `ENABLE ROW LEVEL SECURITY` and `FORCE ROW LEVEL SECURITY` active on `tenants`, `users`, `usage_events`, `ingestion_records`, `dlq_events`, `api_keys`, and `admin_audit_logs`.
- **Event Pipeline Tracking**:
  - Tracks events across `accepted_by_api` → `acked_by_kafka` → `persisted` (PostgreSQL) or `failed` / `dead_lettered` (DLQ).

## Local Development Setup

### 1. Environment Configuration

Copy `.env.example` to `.env`:

```bash
cp .env.example .env
```

### 2. Start PostgreSQL and Kafka (or Full Stack via Docker Compose)

```bash
docker compose up -d postgres kafka
```

Or run all containers (`postgres`, `kafka`, `backend`, `consumer`, `frontend`):

```bash
docker compose up --build -d
```

Then seed local development demo data:

```bash
docker compose exec backend python -m app.seed_50m
```

### 3. Local Backend & Frontend Dev Mode (without full Docker app containers)

**Backend:**

```bash
cd backend
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m app.seed
uvicorn app.main:app --reload --port 8100
```

**Kafka Consumer Worker (in a separate terminal when Kafka is running):**

```bash
cd backend
source .venv/bin/activate
python -m app.consumer_worker
```

**Frontend:**

```bash
cd frontend
npm install
npm run dev
```

Access the UI at `http://localhost:5173` (or `http://localhost:3100` in Docker Compose).

## Local Development Demo Credentials

> **Note:** These credentials are strictly for local development (`APP_ENV=development`) seeded by `python -m app.seed_50m`. Never use these values in production.

| Role             | Email                   | Password               | Tenant                              | Plan       |
| ---------------- | ----------------------- | ---------------------- | ----------------------------------- | ---------- |
| `platform_admin` | `admin@meterflow.local` | `Admin!MeterFlow2026`  | Platform-wide                       | —          |
| `tenant_user`    | `alice@acme.local`      | `Tenant!MeterFlow2026` | Acme Cloud (`acme-cloud`)           | Enterprise |
| `tenant_user`    | `bob@nova.local`        | `Tenant!MeterFlow2026` | Nova AI (`nova-ai`)                 | Pro        |
| `tenant_user`    | `carol@helios.local`    | `Tenant!MeterFlow2026` | Helios Robotics (`helios-robotics`) | Starter    |

## Running Automated Tests

Ensure PostgreSQL (`meterflow-postgres` on port `5435`) is running, then run:

```bash
cd backend
.venv/bin/pytest -v
```

The test suite verifies RBAC boundaries, cross-tenant tampering rejection (query params, headers, path params, request bodies), PostgreSQL RLS enforcement under `meterflow_app`, API key hashing/revocation, and admin audit logging.
