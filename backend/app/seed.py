import asyncio
from datetime import datetime, timedelta, timezone
import os
import random
import uuid

from sqlalchemy import select

from app.config import PLAN_DEFAULT_QUOTAS, get_settings
from app.database import AdminMigrationSessionLocal, init_schema_and_rls
from app.models import (
    AdminAuditLog,
    ApiKey,
    ConsumerHeartbeat,
    DlqEvent,
    IngestionRecord,
    IngestionStageRollup,
    Tenant,
    UsageDailyRollup,
    UsageEvent,
    UsageHourlyRollup,
    User,
)
from app.security import hash_api_key, hash_password


async def seed_database() -> None:
    settings = get_settings()
    if settings.APP_ENV not in ("development", "local", "test"):
        raise RuntimeError(
            f"Refusing to seed demo credentials when APP_ENV={settings.APP_ENV!r}"
        )

    await init_schema_and_rls()

    admin_email = os.environ.get("SEED_ADMIN_EMAIL", "admin@meterflow.local").lower()
    admin_password = os.environ.get("SEED_ADMIN_PASSWORD", "Admin!MeterFlow2026")
    tenant_password = os.environ.get("SEED_TENANT_PASSWORD", "Tenant!MeterFlow2026")

    async with AdminMigrationSessionLocal() as session:
        async with session.begin():
            existing_admin = (
                await session.execute(select(User).where(User.email == admin_email))
            ).scalar_one_or_none()
            if existing_admin:
                print("Database already seeded. Skipping.")
                return

            # 1. Platform Admin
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

            # 2. Three distinct tenants & users
            tenant_specs = [
                {
                    "name": "Acme Cloud",
                    "slug": "acme-cloud",
                    "plan": "enterprise",
                    "user_email": "alice@acme.local",
                    "user_name": "Alice Mercer",
                    "event_count": 72,
                },
                {
                    "name": "Nova AI",
                    "slug": "nova-ai",
                    "plan": "pro",
                    "user_email": "bob@nova.local",
                    "user_name": "Bob Takahashi",
                    "event_count": 54,
                },
                {
                    "name": "Helios Robotics",
                    "slug": "helios-robotics",
                    "plan": "starter",
                    "user_email": "carol@helios.local",
                    "user_name": "Carol Lindqvist",
                    "event_count": 36,
                },
            ]

            event_catalog = [
                ("api.request", "requests", (10, 450)),
                ("llm.tokens", "tokens", (500, 12000)),
                ("compute.gpu_seconds", "seconds", (2, 180)),
                ("storage.gb_hours", "gb_hours", (5, 95)),
            ]

            now = datetime.now(timezone.utc)
            rng = random.Random(42)

            for spec in tenant_specs:
                tenant = Tenant(
                    id=uuid.uuid4(),
                    name=spec["name"],
                    slug=spec["slug"],
                    plan=spec["plan"],
                    status="active",
                    monthly_quota_events=PLAN_DEFAULT_QUOTAS[spec["plan"]],
                )
                session.add(tenant)
                await session.flush()

                t_user = User(
                    id=uuid.uuid4(),
                    email=spec["user_email"],
                    full_name=spec["user_name"],
                    password_hash=hash_password(tenant_password),
                    role="tenant_user",
                    tenant_id=tenant.id,
                    is_active=True,
                )
                session.add(t_user)
                await session.flush()

                # Seed 1 active API key (hash only stored; demo key never exposed in DB)
                demo_raw = f"mf_live_demo_{spec['slug'].replace('-', '_')}_001"
                api_key = ApiKey(
                    id=uuid.uuid4(),
                    tenant_id=tenant.id,
                    name=f"{spec['name']} Production Key",
                    key_prefix=demo_raw[:16],
                    key_hash=hash_api_key(demo_raw),
                    created_by_user_id=t_user.id,
                    last_used_at=now - timedelta(minutes=rng.randint(5, 120)),
                )
                session.add(api_key)
                await session.flush()

                # Seed usage events & pipeline records across last 12 days
                rollup_map: dict[tuple[datetime, str, str], tuple[int, float]] = {}
                for i in range(spec["event_count"]):
                    ev_type, unit, qty_range = event_catalog[i % len(event_catalog)]
                    days_ago = rng.randint(0, 11)
                    hours_ago = rng.randint(0, 23)
                    occurred = now - timedelta(days=days_ago, hours=hours_ago, minutes=rng.randint(0, 59))
                    ingested = occurred + timedelta(seconds=rng.randint(1, 5))
                    persisted = ingested + timedelta(seconds=rng.randint(1, 3))
                    ev_id = f"evt-{spec['slug']}-{i:04d}"
                    qty_val = round(rng.uniform(*qty_range), 2)

                    b_hr = occurred.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
                    rk = (b_hr, ev_type, unit)
                    c0, q0 = rollup_map.get(rk, (0, 0.0))
                    rollup_map[rk] = (c0 + 1, q0 + qty_val)

                    session.add(
                        UsageEvent(
                            tenant_id=tenant.id,
                            event_id=ev_id,
                            event_type=ev_type,
                            quantity=qty_val,
                            unit=unit,
                            attributes={
                                "region": rng.choice(["us-east-1", "eu-west-1", "ap-south-1"]),
                                "service": rng.choice(["gateway", "inference", "worker"]),
                                "plan": spec["plan"],
                            },
                            occurred_at=occurred,
                            ingested_at=ingested,
                            persisted_at=persisted,
                            api_key_id=api_key.id,
                        )
                    )
                    session.add(
                        IngestionRecord(
                            tenant_id=tenant.id,
                            event_id=ev_id,
                            event_type=ev_type,
                            status="persisted",
                            source="api_key",
                            kafka_topic=settings.KAFKA_EVENTS_TOPIC,
                            kafka_partition=i % 3,
                            kafka_offset=1000 + i,
                            accepted_at=ingested,
                            kafka_acked_at=ingested + timedelta(milliseconds=120),
                            persisted_at=persisted,
                        )
                    )

                # Seed sample in-flight & failed/DLQ records per tenant for Ingestion Activity visibility
                for idx, st in enumerate(["accepted_by_api", "acked_by_kafka"]):
                    session.add(
                        IngestionRecord(
                            tenant_id=tenant.id,
                            event_id=f"evt-{spec['slug']}-inflight-{idx}",
                            event_type="api.request",
                            status=st,
                            source="api_key",
                            kafka_topic=settings.KAFKA_EVENTS_TOPIC if st == "acked_by_kafka" else None,
                            kafka_partition=0 if st == "acked_by_kafka" else None,
                            kafka_offset=2000 + idx if st == "acked_by_kafka" else None,
                            accepted_at=now - timedelta(seconds=15),
                            kafka_acked_at=now - timedelta(seconds=10) if st == "acked_by_kafka" else None,
                        )
                    )

                dlq_ev_id = f"evt-{spec['slug']}-dlq-001"
                err_msg = "Schema validation failed: negative quantity not permitted"
                session.add(
                    IngestionRecord(
                        tenant_id=tenant.id,
                        event_id=dlq_ev_id,
                        event_type="llm.tokens",
                        status="dead_lettered",
                        source="api_key",
                        kafka_topic=settings.KAFKA_EVENTS_TOPIC,
                        kafka_partition=1,
                        kafka_offset=2050,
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

                daily_map: dict[tuple[datetime, str, str], tuple[int, float]] = {}
                for (b_hr, ev_type, unit), (cnt, tot_q) in rollup_map.items():
                    session.add(
                        UsageHourlyRollup(
                            tenant_id=tenant.id,
                            bucket_hour=b_hr,
                            event_type=ev_type,
                            unit=unit,
                            event_count=cnt,
                            total_quantity=tot_q,
                        )
                    )
                    b_day = b_hr.replace(hour=0, minute=0, second=0, microsecond=0)
                    dk = (b_day, ev_type, unit)
                    dc, dq = daily_map.get(dk, (0, 0.0))
                    daily_map[dk] = (dc + cnt, dq + tot_q)

                for (b_day, ev_type, unit), (cnt, tot_q) in daily_map.items():
                    session.add(
                        UsageDailyRollup(
                            tenant_id=tenant.id,
                            bucket_day=b_day,
                            event_type=ev_type,
                            unit=unit,
                            event_count=cnt,
                            total_quantity=tot_q,
                        )
                    )
                for st_name, st_cnt in [
                    ("persisted", spec["event_count"]),
                    ("accepted_by_api", 1),
                    ("acked_by_kafka", 1),
                    ("dead_lettered", 1),
                ]:
                    session.add(
                        IngestionStageRollup(
                            tenant_id=tenant.id,
                            status=st_name,
                            shard_id=0,
                            record_count=st_cnt,
                        )
                    )

            session.add(
                ConsumerHeartbeat(
                    consumer_id="seed-worker-preview",
                    consumer_group=settings.KAFKA_CONSUMER_GROUP,
                    status="healthy",
                    processed_count=162,
                    failed_count=3,
                    last_lag=0,
                    last_heartbeat_at=now,
                )
            )
            session.add(
                AdminAuditLog(
                    admin_user_id=admin_user.id,
                    admin_email=admin_user.email,
                    action="seed_local_environment",
                    resource_type="platform",
                    details={"tenants_seeded": len(tenant_specs)},
                    ip_address="127.0.0.1",
                )
            )
    print("Seeded MeterFlow local development database successfully.")


if __name__ == "__main__":
    asyncio.run(seed_database())
