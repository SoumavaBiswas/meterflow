# Operational Runbook

Standard operating procedures for running, monitoring, diagnosing, and maintaining **MeterFlow**.

---

## 1. Start and Stop

```bash
# Start entire stack (Postgres, Kafka, Backend x4 workers, Consumer, Frontend)
docker compose up -d

# Rebuild after code changes and restart backend/consumer
docker compose up -d --build backend consumer

# Stop containers (preserves Postgres & Kafka volumes)
docker compose down

# Stop and WIPE volumes (destructive: deletes 50M dataset!)
# docker compose down -v
```

---

## 2. Health Checks

```bash
# Container status
docker compose ps

# API liveness
curl -s http://127.0.0.1:8100/health

# System Health + RLS verification (Admin JWT required)
curl -s http://127.0.0.1:8100/api/v1/admin/system-health \
  -H "Authorization: Bearer <ADMIN_JWT>" | jq .
```

---

## 3. Kafka Topic Inspection & Consumer Lag Diagnosis

```bash
# List topics and partition count / replication
docker exec meterflow-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

docker exec meterflow-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic meterflow.usage.events

# Inspect consumer group offsets and LAG
docker exec meterflow-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group meterflow-persister-group

# Check consumer heartbeats in PostgreSQL
docker exec meterflow-postgres psql -U meterflow_owner -d meterflow \
  -c "SELECT * FROM consumer_heartbeats ORDER BY last_heartbeat_at DESC;"
```

If lag is growing:
1. Check `docker logs --tail 50 meterflow-consumer` for DB errors or connection issues.
2. Check if `meterflow.usage.events` has only `1` partition; scale partitions (`--partitions 12`) and run additional consumer instances if CPU-bound.

---

## 4. Consumer Restart

```bash
docker compose restart consumer
docker logs -f --tail 50 meterflow-consumer
```

---

## 5. DLQ Inspection and Replay

> Note: `seed.py` and `seed_50m.py` intentionally seed 1 sample unresolved DLQ item per tenant (`"Schema validation failed: negative quantity not permitted"`) for DLQ UI testing.

```bash
# Inspect unresolved DLQ events by reason
docker exec meterflow-postgres psql -U meterflow_owner -d meterflow \
  -c "SELECT id, tenant_id, event_id, event_type, error_reason, retry_count, resolved, created_at FROM dlq_events WHERE resolved = false ORDER BY created_at DESC LIMIT 20;"
```

Replay via UI or API:
- **UI**: Sign in as `platform_admin` → **Kafka & Consumers** (`/admin/kafka`) → click **Retry** on any unresolved DLQ row.
- **API**:
  ```bash
  curl -X POST http://127.0.0.1:8100/api/v1/admin/kafka/dlq/<DLQ_UUID>/retry \
    -H "Authorization: Bearer <ADMIN_JWT>"
  ```

---

## 6. Database Diagnostics

```bash
# Database size and partition row estimates
docker exec meterflow-postgres psql -U meterflow_owner -d meterflow \
  -c "SELECT pg_size_pretty(pg_database_size('meterflow')) AS db_size;" \
  -c "SELECT relname, n_live_tup, n_dead_tup FROM pg_stat_user_tables ORDER BY n_live_tup DESC LIMIT 25;"

# Active queries & locks
docker exec meterflow-postgres psql -U meterflow_owner -d meterflow \
  -c "SELECT pid, state, wait_event_type, wait_event, left(query, 80) AS query FROM pg_stat_activity WHERE datname = 'meterflow' AND state <> 'idle';"

# Verify RLS enforcement on all 10 tables
docker exec meterflow-postgres psql -U meterflow_owner -d meterflow \
  -c "SELECT relname, relrowsecurity, relforcerowsecurity FROM pg_class WHERE relnamespace='public'::regnamespace AND relkind IN ('r','p') ORDER BY relname;"
```

---

## 7. Partition Creation & Maintenance

Weekly partitions for `[-105d, +35d]` are automatically created on backend startup (`ensure_usage_event_partitions()`). To manually verify or create future partitions without restarting:

```bash
# Check if any rows spilled into usage_events_default
docker exec meterflow-postgres psql -U meterflow_owner -d meterflow \
  -c "SELECT count(*) FROM usage_events_default;"

# Trigger partition check via Python helper
cd backend && .venv/bin/python -c "
import asyncio
from app.database import admin_migration_engine, ensure_usage_event_partitions
async def run():
    async with admin_migration_engine.begin() as conn:
        await ensure_usage_event_partitions(conn)
asyncio.run(run())
"
```

---

## 8. Backup and Restore

```bash
# Logical backup of schema + metadata (fast; excludes 50M raw usage_events)
docker exec meterflow-postgres pg_dump -U meterflow_owner -d meterflow \
  --exclude-table-data='usage_events*' -Fc > meterflow_metadata_and_rollups.dump

# Full database backup (23 GB+; use compressed custom format)
docker exec meterflow-postgres pg_dump -U meterflow_owner -d meterflow -Fc > meterflow_full.dump

# Restore into a fresh database
docker exec -i meterflow-postgres pg_restore -U meterflow_owner -d meterflow < meterflow_full.dump
```

---

## 9. Seed & Benchmark Execution

```bash
# Full 50M-row historical seed across 30 tenants
cd backend
KAFKA_ENABLED=false .venv/bin/python -m app.seed_50m --total-events 50000000 --workers 6 --chunk-size 500000

# Mixed 32-writer / 32-reader concurrency benchmark
.venv/bin/python -m app.benchmark_concurrency \
  --base-url http://127.0.0.1:8100 \
  --write-workers 32 --read-workers 32 \
  --batches-per-writer 20 --events-per-batch 50 --reads-per-reader 25
```

---

## 10. Common Local Setup Problems

1. **Port conflicts (`5432`, `8000`, `3000` already in use)**: MeterFlow uses non-default host ports (`5435` Postgres, `8100` Backend, `3100` Frontend, `9094` Kafka) specifically to avoid clashes with existing local services.
2. **Running `pytest` against `meterflow` DB**: `pytest` runs `TRUNCATE ... CASCADE` in `conftest.py`. Always point `DATABASE_URL` and `ADMIN_MIGRATION_DATABASE_URL` at an isolated `meterflow_test` database (see [README.md](../README.md)).
3. **Slow parallel queries / shared memory error in Docker Postgres**: Ensure `shm_size: 2gb` remains set in `docker-compose.yml` (Docker's default `64MB` `/dev/shm` causes parallel index builds and hash joins to fail).
4. **Seeing 30 `Schema validation failed: negative quantity not permitted` DLQ rows after seeding**: These are intentionally seeded sample DLQ records (1 per tenant) so the DLQ monitoring and retry flows can be tested immediately.
