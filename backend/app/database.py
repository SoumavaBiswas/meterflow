from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import AsyncGenerator, Optional
import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.pool import NullPool

from app.config import get_settings


class Base(DeclarativeBase):
    pass


def _make_engine(url: str) -> AsyncEngine:
    if get_settings().APP_ENV == "test":
        return create_async_engine(url, echo=False, poolclass=NullPool)
    return create_async_engine(
        url,
        echo=False,
        pool_size=20,
        max_overflow=25,
        pool_timeout=30,
        pool_pre_ping=True,
    )


settings = get_settings()
app_engine: AsyncEngine = _make_engine(settings.DATABASE_URL)
admin_migration_engine: AsyncEngine = _make_engine(settings.ADMIN_MIGRATION_DATABASE_URL)

AppSessionLocal = async_sessionmaker(
    bind=app_engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)

AdminMigrationSessionLocal = async_sessionmaker(
    bind=admin_migration_engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)


async def set_rls_context(
    session: AsyncSession,
    role: str,
    tenant_id: Optional[uuid.UUID | str] = None,
) -> None:
    """Bind PostgreSQL session-local RLS variables for the current transaction.

    Uses set_config(..., true) so values are transaction-scoped (LOCAL) and
    cannot leak across pooled connections.
    """
    tenant_str = str(tenant_id) if tenant_id else ""
    await session.execute(
        text("SELECT set_config('app.current_role', :role, true)"),
        {"role": role},
    )
    await session.execute(
        text("SELECT set_config('app.current_tenant_id', :tenant_id, true)"),
        {"tenant_id": tenant_str},
    )


@asynccontextmanager
async def open_rls_session(
    role: str,
    tenant_id: Optional[uuid.UUID | str] = None,
) -> AsyncGenerator[AsyncSession, None]:
    """Open an application DB session with explicit transaction-local RLS context."""
    async with AppSessionLocal() as session:
        async with session.begin():
            await set_rls_context(session, role=role, tenant_id=tenant_id)
            yield session


def get_weekly_partition_bounds(
    days_back: int = 105,
    days_forward: int = 35,
) -> list[tuple[str, datetime, datetime]]:
    """Return deterministic 7-day UTC partition boundaries."""
    now = datetime.now(timezone.utc)
    # Align to Monday 00:00 UTC for stable deterministic partition names
    anchor = (now - timedelta(days=now.weekday())).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    start_week = anchor - timedelta(days=((days_back // 7) + 1) * 7)
    end_week = anchor + timedelta(days=((days_forward // 7) + 2) * 7)

    bounds: list[tuple[str, datetime, datetime]] = []
    cur = start_week
    while cur < end_week:
        nxt = cur + timedelta(days=7)
        part_name = f"usage_events_w_{cur.strftime('%Y_%m_%d')}"
        bounds.append((part_name, cur, nxt))
        cur = nxt
    return bounds


async def ensure_usage_event_partitions(conn) -> None:
    """Ensure weekly range partitions + default partition exist on usage_events."""
    for part_name, start_dt, end_dt in get_weekly_partition_bounds():
        await conn.execute(
            text(
                f"CREATE TABLE IF NOT EXISTS {part_name} "
                f"PARTITION OF usage_events "
                f"FOR VALUES FROM ('{start_dt.isoformat()}') TO ('{end_dt.isoformat()}')"
            )
        )
    await conn.execute(
        text(
            "CREATE TABLE IF NOT EXISTS usage_events_default "
            "PARTITION OF usage_events DEFAULT"
        )
    )


async def init_schema_and_rls() -> None:
    """Create tables using the owner/migration engine, ensure partitions, and apply RLS.

    Uses a transaction advisory lock so multi-worker Uvicorn startup never collides
    with concurrent DROP/CREATE POLICY catalog updates.
    """
    from app import models  # noqa: F401

    sql_dir = Path(__file__).parent / "sql"
    init_roles_sql = (sql_dir / "init_roles.sql").read_text(encoding="utf-8")
    rls_sql = (sql_dir / "rls_policies.sql").read_text(encoding="utf-8")

    async with admin_migration_engine.begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(987654321)"))
        await conn.execute(text(init_roles_sql))

        # Upgrade unpartitioned legacy usage_events table if present
        relkind = (
            await conn.execute(
                text(
                    "SELECT relkind::text FROM pg_class "
                    "WHERE relnamespace = 'public'::regnamespace AND relname = 'usage_events'"
                )
            )
        ).scalar_one_or_none()
        if relkind == "r":
            await conn.execute(text("DROP TABLE usage_events CASCADE"))

        await conn.run_sync(Base.metadata.create_all)
        await ensure_usage_event_partitions(conn)

        # Ensure critical descending index exists even on upgraded DBs
        await conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_usage_events_occurred_desc "
                "ON usage_events (occurred_at DESC)"
            )
        )

        # Apply RLS policies only if not already enforced on all core tables
        enforced_count = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM pg_class "
                    "WHERE relnamespace = 'public'::regnamespace "
                    "AND relname IN ('usage_events', 'usage_hourly_rollups', 'usage_daily_rollups', 'ingestion_stage_rollups') "
                    "AND relrowsecurity = true AND relforcerowsecurity = true"
                )
            )
        ).scalar_one()
        if int(enforced_count) < 4:
            for statement in _split_sql_statements(rls_sql):
                if statement:
                    await conn.execute(text(statement))


def _split_sql_statements(sql_text: str) -> list[str]:
    """Split plain SQL statements by semicolon while stripping line comments."""
    lines = [
        line for line in sql_text.splitlines() if not line.strip().startswith("--")
    ]
    cleaned = "\n".join(lines)
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]
