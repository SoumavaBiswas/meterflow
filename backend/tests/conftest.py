import os

# Force test environment before importing app modules
os.environ["APP_ENV"] = "test"
os.environ["KAFKA_ENABLED"] = "false"
os.environ.setdefault(
    "DATABASE_URL",
    "postgresql+asyncpg://meterflow_app:dev_app_password_change_me@localhost:5435/meterflow",
)
os.environ.setdefault(
    "ADMIN_MIGRATION_DATABASE_URL",
    "postgresql+asyncpg://meterflow_owner:dev_owner_password_change_me@localhost:5435/meterflow",
)
os.environ.setdefault(
    "JWT_SECRET_KEY",
    "test-only-jwt-secret-key-at-least-32-characters-long",
)

from datetime import datetime, timedelta, timezone
import uuid
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text

from app.database import AdminMigrationSessionLocal, init_schema_and_rls
from app.main import app
from app.models import (
    ApiKey,
    IngestionRecord,
    IngestionStageRollup,
    Tenant,
    UsageDailyRollup,
    UsageEvent,
    UsageHourlyRollup,
    User,
)
from app.security import create_access_token, generate_api_key_secret, hash_password


@pytest_asyncio.fixture(scope="session", autouse=True)
async def setup_test_database():
    await init_schema_and_rls()
    yield


@pytest_asyncio.fixture
async def seeded_fixtures():
    """Provide clean isolated test tenants, users, API keys, and events."""
    async with AdminMigrationSessionLocal() as session:
        async with session.begin():
            await session.execute(
                text(
                    "TRUNCATE TABLE admin_audit_logs, dlq_events, ingestion_records, "
                    "ingestion_stage_rollups, usage_hourly_rollups, usage_daily_rollups, "
                    "usage_events, api_keys, users, tenants, consumer_heartbeats CASCADE"
                )
            )

            admin = User(
                id=uuid.uuid4(),
                email="admin.test@meterflow.local",
                full_name="Test Platform Admin",
                password_hash=hash_password("TestAdminPass!123"),
                role="platform_admin",
                tenant_id=None,
                is_active=True,
            )
            session.add(admin)

            tenant_a = Tenant(
                id=uuid.uuid4(),
                name="Alpha Corp",
                slug="alpha-corp",
                plan="pro",
                status="active",
                monthly_quota_events=1_000_000,
            )
            tenant_b = Tenant(
                id=uuid.uuid4(),
                name="Beta Labs",
                slug="beta-labs",
                plan="starter",
                status="active",
                monthly_quota_events=100_000,
            )
            tenant_c = Tenant(
                id=uuid.uuid4(),
                name="Gamma IoT",
                slug="gamma-iot",
                plan="free",
                status="active",
                monthly_quota_events=10_000,
            )
            session.add_all([tenant_a, tenant_b, tenant_c])
            await session.flush()

            user_a = User(
                id=uuid.uuid4(),
                email="alice@alpha.local",
                full_name="Alice Alpha",
                password_hash=hash_password("TenantPass!123"),
                role="tenant_user",
                tenant_id=tenant_a.id,
                is_active=True,
            )
            user_b = User(
                id=uuid.uuid4(),
                email="bob@beta.local",
                full_name="Bob Beta",
                password_hash=hash_password("TenantPass!123"),
                role="tenant_user",
                tenant_id=tenant_b.id,
                is_active=True,
            )
            user_c = User(
                id=uuid.uuid4(),
                email="carol@gamma.local",
                full_name="Carol Gamma",
                password_hash=hash_password("TenantPass!123"),
                role="tenant_user",
                tenant_id=tenant_c.id,
                is_active=True,
            )
            session.add_all([user_a, user_b, user_c])
            await session.flush()

            raw_a, prefix_a, hash_a = generate_api_key_secret()
            raw_b, prefix_b, hash_b = generate_api_key_secret()
            key_a = ApiKey(
                id=uuid.uuid4(),
                tenant_id=tenant_a.id,
                name="Alpha Key",
                key_prefix=prefix_a,
                key_hash=hash_a,
                created_by_user_id=user_a.id,
            )
            key_b = ApiKey(
                id=uuid.uuid4(),
                tenant_id=tenant_b.id,
                name="Beta Key",
                key_prefix=prefix_b,
                key_hash=hash_b,
                created_by_user_id=user_b.id,
            )
            session.add_all([key_a, key_b])
            await session.flush()

            now = datetime.now(timezone.utc)
            ev_a = UsageEvent(
                id=uuid.uuid4(),
                tenant_id=tenant_a.id,
                event_id="alpha-evt-1",
                event_type="api.request",
                quantity=42.0,
                unit="requests",
                attributes={"secret_tag": "alpha_only"},
                occurred_at=now - timedelta(hours=1),
                ingested_at=now - timedelta(minutes=59),
                persisted_at=now - timedelta(minutes=58),
                api_key_id=key_a.id,
            )
            ev_b = UsageEvent(
                id=uuid.uuid4(),
                tenant_id=tenant_b.id,
                event_id="beta-evt-1",
                event_type="llm.tokens",
                quantity=9999.0,
                unit="tokens",
                attributes={"secret_tag": "beta_confidential"},
                occurred_at=now - timedelta(hours=1),
                ingested_at=now - timedelta(minutes=59),
                persisted_at=now - timedelta(minutes=58),
                api_key_id=key_b.id,
            )
            session.add_all([ev_a, ev_b])

            rec_a = IngestionRecord(
                id=uuid.uuid4(),
                tenant_id=tenant_a.id,
                event_id="alpha-evt-1",
                event_type="api.request",
                status="persisted",
                accepted_at=now - timedelta(minutes=59),
                persisted_at=now - timedelta(minutes=58),
            )
            rec_b = IngestionRecord(
                id=uuid.uuid4(),
                tenant_id=tenant_b.id,
                event_id="beta-evt-1",
                event_type="llm.tokens",
                status="dead_lettered",
                error_message="beta_secret_error",
                accepted_at=now - timedelta(minutes=59),
                failed_at=now - timedelta(minutes=58),
            )
            session.add_all([rec_a, rec_b])
            bucket_hr = (now - timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
            bucket_day = bucket_hr.replace(hour=0, minute=0, second=0, microsecond=0)
            session.add_all(
                [
                    UsageHourlyRollup(
                        tenant_id=tenant_a.id,
                        bucket_hour=bucket_hr,
                        event_type="api.request",
                        unit="requests",
                        event_count=1,
                        total_quantity=42.0,
                    ),
                    UsageHourlyRollup(
                        tenant_id=tenant_b.id,
                        bucket_hour=bucket_hr,
                        event_type="llm.tokens",
                        unit="tokens",
                        event_count=1,
                        total_quantity=9999.0,
                    ),
                    UsageDailyRollup(
                        tenant_id=tenant_a.id,
                        bucket_day=bucket_day,
                        event_type="api.request",
                        unit="requests",
                        event_count=1,
                        total_quantity=42.0,
                    ),
                    UsageDailyRollup(
                        tenant_id=tenant_b.id,
                        bucket_day=bucket_day,
                        event_type="llm.tokens",
                        unit="tokens",
                        event_count=1,
                        total_quantity=9999.0,
                    ),
                    IngestionStageRollup(
                        tenant_id=tenant_a.id,
                        status="persisted",
                        shard_id=0,
                        record_count=1,
                    ),
                    IngestionStageRollup(
                        tenant_id=tenant_b.id,
                        status="dead_lettered",
                        shard_id=0,
                        record_count=1,
                    ),
                ]
            )

    return {
        "admin": admin,
        "admin_token": create_access_token(admin),
        "tenant_a": tenant_a,
        "tenant_b": tenant_b,
        "tenant_c": tenant_c,
        "user_a": user_a,
        "user_b": user_b,
        "user_c": user_c,
        "token_a": create_access_token(user_a),
        "token_b": create_access_token(user_b),
        "token_c": create_access_token(user_c),
        "key_a": key_a,
        "raw_key_a": raw_a,
        "key_b": key_b,
        "raw_key_b": raw_b,
        "ev_a": ev_a,
        "ev_b": ev_b,
    }


@pytest_asyncio.fixture
async def client():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
