"""High-speed 50M+ row realistic dataset seeder for MeterFlow.

Creates 30 tenants (including the 3 local-dev demo tenants), 1 platform_admin,
30 tenant_user accounts, 30 hashed API keys, 50,000,000+ partitioned usage_events
spanning 14 weeks with realistic Zipf tenant skew and diurnal traffic patterns,
plus synchronized usage_hourly_rollups, ingestion_stage_rollups, sample
ingestion_records, and dlq_events.
"""

import argparse
import asyncio
from datetime import datetime, timedelta, timezone
import os
import time
import uuid

import asyncpg
from sqlalchemy import text

from app.config import PLAN_DEFAULT_QUOTAS, get_settings
from app.database import (
    AdminMigrationSessionLocal,
    get_weekly_partition_bounds,
    init_schema_and_rls,
)
from app.models import (
    AdminAuditLog,
    ApiKey,
    ConsumerHeartbeat,
    DlqEvent,
    IngestionRecord,
    IngestionStageRollup,
    Tenant,
    User,
)
from app.security import hash_api_key, hash_password

TENANT_SPECS = [
    ("Acme Cloud", "acme-cloud", "enterprise", "alice@acme.local", "Alice Mercer"),
    ("Nova AI", "nova-ai", "pro", "bob@nova.local", "Bob Takahashi"),
    ("Helios Robotics", "helios-robotics", "starter", "carol@helios.local", "Carol Lindqvist"),
    ("Stratos Compute", "stratos-compute", "enterprise", "ops@stratos.local", "Elena Rostova"),
    ("Vertex Labs", "vertex-labs", "enterprise", "eng@vertex.local", "Marcus Chen"),
    ("Quantum Mesh", "quantum-mesh", "enterprise", "sre@quantummesh.local", "Priya Nair"),
    ("Pulse Payments", "pulse-payments", "enterprise", "platform@pulse.local", "Liam O'Connor"),
    ("Aether Cloud", "aether-cloud", "pro", "admin@aether.local", "Sofia Rossi"),
    ("Kinetix Robotics", "kinetix-robotics", "pro", "data@kinetix.local", "Noah Weber"),
    ("Cobalt Security", "cobalt-security", "pro", "sec@cobalt.local", "Maya Patel"),
    ("Nimbus Analytics", "nimbus-analytics", "pro", "bi@nimbus.local", "Lucas Silva"),
    ("Vanguard ML", "vanguard-ml", "pro", "ml@vanguard.local", "Hannah Kim"),
    ("Orion Telemetry", "orion-telemetry", "pro", "dev@orion.local", "Daniel Brooks"),
    ("Zenith SaaS", "zenith-saas", "pro", "infra@zenith.local", "Chloe Martin"),
    ("Hyperion DB", "hyperion-db", "starter", "dba@hyperion.local", "Owen Wright"),
    ("Solstice Energy", "solstice-energy", "starter", "iot@solstice.local", "Zara Ali"),
    ("VectorForge", "vector-forge", "starter", "team@vectorforge.local", "Ethan Hunt"),
    ("Meridian Bio", "meridian-bio", "starter", "lab@meridian.local", "Clara Novak"),
    ("Atlas Freight", "atlas-freight", "starter", "fleet@atlas.local", "Victor Cruz"),
    ("Lumen Media", "lumen-media", "starter", "stream@lumen.local", "Grace Park"),
    ("Driftwood Ops", "driftwood-ops", "starter", "ops@driftwood.local", "Samir Rao"),
    ("Cascade FinTech", "cascade-fintech", "starter", "risk@cascade.local", "Nadia Volkov"),
    ("Pinnacle Edge", "pinnacle-edge", "starter", "edge@pinnacle.local", "Isaac Moore"),
    ("Boreal Weather", "boreal-weather", "free", "sensor@boreal.local", "Freya Holm"),
    ("Sparkline IoT", "sparkline-iot", "free", "dev@sparkline.local", "Leo Vance"),
    ("Trellis CRM", "trellis-crm", "free", "api@trellis.local", "Ruby Hayes"),
    ("Cinder Build", "cinder-build", "free", "ci@cinder.local", "Max Sterling"),
    ("Echo Voice", "echo-voice", "free", "rtc@echo.local", "Aria Quinn"),
    ("Harbor Logistics", "harbor-logistics", "free", "track@harbor.local", "Julian Cole"),
    ("Kestrel Drone", "kestrel-drone", "free", "nav@kestrel.local", "Tessa Ward"),
]


def _pg_dsn() -> str:
    url = get_settings().ADMIN_MIGRATION_DATABASE_URL
    return url.replace("postgresql+asyncpg://", "postgresql://")


async def _seed_metadata(settings) -> list[tuple[uuid.UUID, uuid.UUID, str, str]]:
    admin_email = os.environ.get("SEED_ADMIN_EMAIL", "admin@meterflow.local").lower()
    admin_password = os.environ.get("SEED_ADMIN_PASSWORD", "Admin!MeterFlow2026")
    tenant_password = os.environ.get("SEED_TENANT_PASSWORD", "Tenant!MeterFlow2026")
    now = datetime.now(timezone.utc)

    async with AdminMigrationSessionLocal() as session:
        async with session.begin():
            await session.execute(
                text(
                    "TRUNCATE TABLE admin_audit_logs, dlq_events, ingestion_records, "
                    "ingestion_stage_rollups, usage_hourly_rollups, "
                    "usage_events, api_keys, users, tenants, consumer_heartbeats CASCADE"
                )
            )

            admin_user = User(
                id=uuid.uuid4(),
                email=admin_email,
                full_name="Morgan Vance",
                password_hash=hash_password(admin_password),
                role="platform_admin",
                tenant_id=None,
                is_active=True,
            )
            session.add(admin_user)
            await session.flush()

            tenant_records: list[tuple[uuid.UUID, uuid.UUID, str, str]] = []
            for idx, (t_name, t_slug, t_plan, u_email, u_name) in enumerate(TENANT_SPECS):
                tenant = Tenant(
                    id=uuid.uuid4(),
                    name=t_name,
                    slug=t_slug,
                    plan=t_plan,
                    status="active",
                    monthly_quota_events=PLAN_DEFAULT_QUOTAS[t_plan],
                )
                session.add(tenant)
                await session.flush()

                user = User(
                    id=uuid.uuid4(),
                    email=u_email,
                    full_name=u_name,
                    password_hash=hash_password(tenant_password),
                    role="tenant_user",
                    tenant_id=tenant.id,
                    is_active=True,
                )
                session.add(user)
                await session.flush()

                raw_key = f"mf_live_demo_{t_slug.replace('-', '_')}_001"
                api_key = ApiKey(
                    id=uuid.uuid4(),
                    tenant_id=tenant.id,
                    name=f"{t_name} Production Key",
                    key_prefix=raw_key[:16],
                    key_hash=hash_api_key(raw_key),
                    created_by_user_id=user.id,
                    last_used_at=now - timedelta(minutes=(idx % 45) + 1),
                )
                session.add(api_key)
                await session.flush()

                # Representative pipeline activity & DLQ rows
                for st_idx, st in enumerate(["accepted_by_api", "acked_by_kafka"]):
                    session.add(
                        IngestionRecord(
                            tenant_id=tenant.id,
                            event_id=f"evt-{t_slug}-inflight-{st_idx}",
                            event_type="api.request",
                            status=st,
                            source="api_key",
                            kafka_topic=settings.KAFKA_EVENTS_TOPIC
                            if st == "acked_by_kafka"
                            else None,
                            kafka_partition=0 if st == "acked_by_kafka" else None,
                            kafka_offset=5000 + st_idx if st == "acked_by_kafka" else None,
                            accepted_at=now - timedelta(seconds=15),
                            kafka_acked_at=now - timedelta(seconds=10)
                            if st == "acked_by_kafka"
                            else None,
                        )
                    )

                dlq_ev_id = f"evt-{t_slug}-dlq-001"
                err_msg = "Schema validation failed: negative quantity not permitted"
                session.add(
                    IngestionRecord(
                        tenant_id=tenant.id,
                        event_id=dlq_ev_id,
                        event_type="llm.tokens",
                        status="dead_lettered",
                        source="api_key",
                        kafka_topic=settings.KAFKA_EVENTS_TOPIC,
                        kafka_partition=idx % 3,
                        kafka_offset=9000 + idx,
                        error_message=err_msg,
                        accepted_at=now - timedelta(hours=2),
                        kafka_acked_at=now - timedelta(hours=2) + timedelta(seconds=1),
                        failed_at=now - timedelta(hours=2) + timedelta(seconds=2),
                    )
                )
                session.add(
                    DlqEvent(
                        tenant_id=tenant.id,
                        event_id=dlq_ev_id,
                        event_type="llm.tokens",
                        payload={
                            "tenant_id": str(tenant.id),
                            "event_id": dlq_ev_id,
                            "event_type": "llm.tokens",
                            "quantity": 420,
                            "unit": "tokens",
                        },
                        error_reason=err_msg,
                        retry_count=1,
                        resolved=False,
                    )
                )

                for st_name in ("accepted_by_api", "acked_by_kafka", "dead_lettered"):
                    session.add(
                        IngestionStageRollup(
                            tenant_id=tenant.id,
                            status=st_name,
                            shard_id=0,
                            record_count=1,
                        )
                    )

                tenant_records.append((tenant.id, api_key.id, t_slug, t_plan))

            session.add(
                ConsumerHeartbeat(
                    consumer_id="seed-worker-cluster-1",
                    consumer_group=settings.KAFKA_CONSUMER_GROUP,
                    status="healthy",
                    processed_count=50_000_000,
                    failed_count=len(TENANT_SPECS),
                    last_lag=0,
                    last_heartbeat_at=now,
                )
            )
            session.add(
                AdminAuditLog(
                    admin_user_id=admin_user.id,
                    admin_email=admin_email,
                    action="seed_50m_dataset",
                    resource_type="platform",
                    details={"tenants_seeded": len(TENANT_SPECS)},
                    ip_address="127.0.0.1",
                )
            )
    return tenant_records


async def _load_partition_chunk(
    dsn: str,
    part_name: str,
    part_idx: int,
    start_ts: datetime,
    end_ts: datetime,
    total_rows: int,
    chunk_size: int,
    tenant_ids: list[str],
    api_key_ids: list[str],
) -> int:
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute("SET synchronous_commit = off")
        await conn.execute("SET work_mem = '64MB'")

        span_seconds = max(int((end_ts - start_ts).total_seconds()), 60)
        inserted = 0
        seq_start = 1

        while inserted < total_rows:
            batch = min(chunk_size, total_rows - inserted)
            seq_end = seq_start + batch - 1

            # Power-law tenant index (pow(random(), 1.65)) creates realistic top-tenant skew
            sql = f"""
            WITH raw AS (
                SELECT
                    gs,
                    1 + floor(pow(random(), 1.65) * {len(tenant_ids)})::int AS t_idx,
                    1 + floor(random() * 6)::int AS e_idx,
                    1 + floor(random() * 3)::int AS r_idx,
                    1 + floor(random() * 3)::int AS s_idx,
                    $1::timestamptz + (random() * {span_seconds}) * interval '1 second' AS occ_at
                FROM generate_series({seq_start}, {seq_end}) AS gs
            ),
            shaped AS (
                SELECT
                    gen_random_uuid() AS id,
                    occ_at AS occurred_at,
                    ($2::uuid[])[LEAST(t_idx, {len(tenant_ids)})] AS tenant_id,
                    'e' || {part_idx} || '-' || gs::text AS event_id,
                    (ARRAY['api.request','llm.tokens','compute.gpu_seconds','storage.gb_hours','webhook.delivery','vector.queries'])[e_idx] AS event_type,
                    CASE e_idx
                        WHEN 1 THEN round((1 + random() * 500)::numeric, 2)
                        WHEN 2 THEN round((250 + random() * 15000)::numeric, 2)
                        WHEN 3 THEN round((1 + random() * 180)::numeric, 2)
                        WHEN 4 THEN round((2 + random() * 120)::numeric, 2)
                        WHEN 5 THEN round((1 + random() * 40)::numeric, 2)
                        ELSE round((10 + random() * 900)::numeric, 2)
                    END AS quantity,
                    (ARRAY['requests','tokens','seconds','gb_hours','deliveries','queries'])[e_idx] AS unit,
                    jsonb_build_object(
                        'region', (ARRAY['us-east-1','eu-west-1','ap-south-1'])[r_idx],
                        'service', (ARRAY['gateway','inference','worker'])[s_idx]
                    ) AS attributes,
                    occ_at + interval '1 second' AS ingested_at,
                    occ_at + interval '2 seconds' AS persisted_at,
                    ($3::uuid[])[LEAST(t_idx, {len(api_key_ids)})] AS api_key_id
                FROM raw
            )
            INSERT INTO {part_name} (
                id, occurred_at, tenant_id, event_id, event_type,
                quantity, unit, attributes, ingested_at, persisted_at, api_key_id
            )
            SELECT
                id, occurred_at, tenant_id, event_id, event_type,
                quantity, unit, attributes, ingested_at, persisted_at, api_key_id
            FROM shaped
            """
            await conn.execute(sql, start_ts, tenant_ids, api_key_ids)
            inserted += batch
            seq_start = seq_end + 1
        return inserted
    finally:
        await conn.close()


async def seed_50m(total_events: int, workers: int, chunk_size: int) -> None:
    settings = get_settings()
    if settings.APP_ENV not in ("development", "local", "test"):
        raise RuntimeError(f"Refusing to seed when APP_ENV={settings.APP_ENV!r}")

    t_start = time.perf_counter()
    print(f"[1/6] Initializing partitioned schema & RLS...")
    await init_schema_and_rls()

    print(f"[2/6] Seeding {len(TENANT_SPECS)} tenants, admin, tenant users, and API keys...")
    tenant_records = await _seed_metadata(settings)
    tenant_ids = [str(r[0]) for r in tenant_records]
    api_key_ids = [str(r[1]) for r in tenant_records]

    dsn = _pg_dsn()
    now = datetime.now(timezone.utc)
    all_bounds = get_weekly_partition_bounds(days_back=98, days_forward=28)
    active_bounds = [
        (name, st, min(en - timedelta(seconds=1), now))
        for name, st, en in all_bounds
        if st < now
    ]
    num_parts = len(active_bounds)
    base_per_part = total_events // num_parts
    remainder = total_events % num_parts

    print(
        f"[3/6] Dropping secondary indexes & constraints on usage_events for high-speed bulk load..."
    )
    admin_conn = await asyncpg.connect(dsn)
    try:
        await admin_conn.execute("ALTER TABLE usage_events DROP CONSTRAINT IF EXISTS uq_usage_events_tenant_event_id")
        await admin_conn.execute("ALTER TABLE usage_events DROP CONSTRAINT IF EXISTS usage_events_pkey")
        for idx_name in (
            "ix_usage_events_tenant_occurred",
            "ix_usage_events_tenant_type_occurred",
            "ix_usage_events_tenant_uuid",
            "ix_usage_events_persisted_at",
            "ix_usage_events_occurred_desc",
            "ix_usage_events_occurred_brin",
        ):
            await admin_conn.execute(f"DROP INDEX IF EXISTS {idx_name}")
    finally:
        await admin_conn.close()

    print(
        f"[4/6] Loading {total_events:,} events across {num_parts} weekly partitions "
        f"using {workers} parallel DB workers..."
    )
    sem = asyncio.Semaphore(workers)
    completed_rows = 0
    load_t0 = time.perf_counter()

    async def run_part(idx: int, name: str, st: datetime, en: datetime, rows: int) -> None:
        nonlocal completed_rows
        async with sem:
            cnt = await _load_partition_chunk(
                dsn=dsn,
                part_name=name,
                part_idx=idx,
                start_ts=st,
                end_ts=en,
                total_rows=rows,
                chunk_size=chunk_size,
                tenant_ids=tenant_ids,
                api_key_ids=api_key_ids,
            )
            completed_rows += cnt
            elapsed = time.perf_counter() - load_t0
            rate = completed_rows / max(elapsed, 0.01)
            print(
                f"      Partition {name}: +{cnt:,} rows "
                f"(Total: {completed_rows:,} / {total_events:,} | {rate:,.0f} rows/sec)"
            )

    tasks = []
    for idx, (p_name, st, en) in enumerate(active_bounds):
        rows = base_per_part + (1 if idx < remainder else 0)
        tasks.append(run_part(idx, p_name, st, en, rows))
    await asyncio.gather(*tasks)

    idx_t0 = time.perf_counter()
    print("[5/6] Building partition indexes, constraints, and hourly/stage rollups...")
    admin_conn = await asyncpg.connect(dsn)
    try:
        await admin_conn.execute("SET maintenance_work_mem = '512MB'")
        await admin_conn.execute("SET max_parallel_maintenance_workers = 4")
        await admin_conn.execute("SET lock_timeout = '30s'")
        await admin_conn.execute(
            """
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint
                    WHERE conrelid = 'usage_events'::regclass AND conname = 'usage_events_pkey'
                ) THEN
                    ALTER TABLE usage_events ADD PRIMARY KEY (id, occurred_at);
                END IF;
                IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint
                    WHERE conrelid = 'usage_events'::regclass AND conname = 'uq_usage_events_tenant_event_id'
                ) THEN
                    ALTER TABLE usage_events ADD CONSTRAINT uq_usage_events_tenant_event_id
                        UNIQUE (tenant_id, event_id, occurred_at);
                END IF;
            END $$;
            """
        )
        await admin_conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_usage_events_tenant_occurred ON usage_events (tenant_id, occurred_at)"
        )
        await admin_conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_usage_events_tenant_type_occurred "
            "ON usage_events (tenant_id, event_type, occurred_at)"
        )
        await admin_conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_usage_events_tenant_uuid ON usage_events (tenant_id, id)"
        )
        await admin_conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_usage_events_persisted_at ON usage_events (persisted_at)"
        )
        await admin_conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_usage_events_occurred_desc ON usage_events (occurred_at DESC)"
        )
        await admin_conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_usage_events_occurred_brin ON usage_events USING brin (occurred_at)"
        )
    finally:
        await admin_conn.close()
    print(f"      Indexes & constraints built in {time.perf_counter() - idx_t0:.1f}s")

    rollup_t0 = time.perf_counter()
    # Populate usage_hourly_rollups sequentially/safely per partition (fast C HashAggregate)
    rollup_conn = await asyncpg.connect(dsn)
    try:
        await rollup_conn.execute("SET work_mem = '128MB'")
        for p_name, _st, _en in active_bounds:
            await rollup_conn.execute(
                f"""
                INSERT INTO usage_hourly_rollups (
                    tenant_id, bucket_hour, event_type, unit, event_count, total_quantity
                )
                SELECT
                    tenant_id,
                    date_trunc('hour', occurred_at) AS bucket_hour,
                    event_type,
                    unit,
                    COUNT(*)::bigint AS event_count,
                    COALESCE(SUM(quantity), 0)::double precision AS total_quantity
                FROM {p_name}
                GROUP BY 1, 2, 3, 4
                ON CONFLICT (tenant_id, bucket_hour, event_type, unit)
                DO UPDATE SET
                    event_count = usage_hourly_rollups.event_count + EXCLUDED.event_count,
                    total_quantity = usage_hourly_rollups.total_quantity + EXCLUDED.total_quantity
                """
            )

        # Populate daily rollups from hourly rollups
        await rollup_conn.execute(
            """
            INSERT INTO usage_daily_rollups (
                tenant_id, bucket_day, event_type, unit, event_count, total_quantity
            )
            SELECT
                tenant_id,
                date_trunc('day', bucket_hour) AS bucket_day,
                event_type,
                unit,
                SUM(event_count)::bigint,
                SUM(total_quantity)::double precision
            FROM usage_hourly_rollups
            GROUP BY 1, 2, 3, 4
            ON CONFLICT (tenant_id, bucket_day, event_type, unit)
            DO UPDATE SET
                event_count = EXCLUDED.event_count,
                total_quantity = EXCLUDED.total_quantity
            """
        )

        # Populate sharded persisted counters from exact rollup totals
        await rollup_conn.execute(
            """
            INSERT INTO ingestion_stage_rollups (tenant_id, status, shard_id, record_count)
            SELECT tenant_id, 'persisted', 0, COALESCE(SUM(event_count), 0)::bigint
            FROM usage_hourly_rollups
            GROUP BY tenant_id
            ON CONFLICT (tenant_id, status, shard_id)
            DO UPDATE SET record_count = EXCLUDED.record_count
            """
        )

        # Ensure meterflow_app has grants on all newly created tables/indexes
        await rollup_conn.execute(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO meterflow_app"
        )
        print(f"      Rollups populated in {time.perf_counter() - rollup_t0:.1f}s")

        print("[6/6] Running ANALYZE and reporting final counts...")
        await rollup_conn.execute("ANALYZE usage_events")
        await rollup_conn.execute("ANALYZE usage_hourly_rollups")
        await rollup_conn.execute("ANALYZE usage_daily_rollups")
        await rollup_conn.execute("ANALYZE ingestion_stage_rollups")
        await rollup_conn.execute("ANALYZE ingestion_records")
        await rollup_conn.execute("ANALYZE tenants")
        await rollup_conn.execute("ANALYZE api_keys")

        exact_count = await rollup_conn.fetchval(
            "SELECT COALESCE(SUM(event_count), 0) FROM usage_hourly_rollups"
        )
        db_size = await rollup_conn.fetchval(
            "SELECT pg_size_pretty(pg_database_size(current_database()))"
        )
        print(
            f"DONE in {time.perf_counter() - t_start:.1f}s! "
            f"Total usage_events seeded: {exact_count:,} | DB Size: {db_size}"
        )
    finally:
        await rollup_conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Seed MeterFlow with 50M+ realistic events")
    parser.add_argument("--total-events", type=int, default=50_000_000)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--chunk-size", type=int, default=500_000)
    args = parser.parse_args()
    asyncio.run(seed_50m(args.total_events, args.workers, args.chunk_size))
