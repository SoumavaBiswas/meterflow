import pytest
from sqlalchemy import text
from sqlalchemy.exc import ProgrammingError

from app.database import AppSessionLocal, open_rls_session


@pytest.mark.asyncio
async def test_rls_enabled_and_forced_on_all_tenant_tables(seeded_fixtures):
    async with open_rls_session(role="platform_admin") as session:
        rows = (
            await session.execute(
                text(
                    """
                    SELECT relname, relrowsecurity, relforcerowsecurity
                    FROM pg_class
                    WHERE relnamespace = 'public'::regnamespace
                      AND relkind IN ('r', 'p')
                      AND relname IN (
                          'tenants', 'users', 'usage_events', 'usage_hourly_rollups',
                          'usage_daily_rollups', 'ingestion_stage_rollups', 'ingestion_records',
                          'dlq_events', 'api_keys', 'admin_audit_logs'
                      )
                    """
                )
            )
        ).all()
        assert len(rows) == 10
        for table_name, enabled, forced in rows:
            assert enabled is True, f"RLS not enabled on {table_name}"
            assert forced is True, f"RLS not forced on {table_name}"


@pytest.mark.asyncio
async def test_rls_fail_closed_without_session_context(seeded_fixtures):
    # Connecting as non-superuser meterflow_app WITHOUT setting app.current_role/tenant_id
    async with AppSessionLocal() as session:
        async with session.begin():
            rows = (await session.execute(text("SELECT id FROM usage_events"))).all()
            assert rows == []

            with pytest.raises(ProgrammingError):
                await session.execute(
                    text(
                        "INSERT INTO usage_events (id, tenant_id, event_id, event_type, quantity, unit, attributes, occurred_at, ingested_at, persisted_at) "
                        "VALUES (gen_random_uuid(), :tid, 'rls-fail-1', 'api.request', 1, 'requests', '{}'::jsonb, now(), now(), now())"
                    ),
                    {"tid": str(seeded_fixtures["tenant_a"].id)},
                )


@pytest.mark.asyncio
async def test_rls_blocks_cross_tenant_sql_even_without_where_clause(seeded_fixtures):
    tenant_a_id = seeded_fixtures["tenant_a"].id
    tenant_b_id = seeded_fixtures["tenant_b"].id

    # Query WITHOUT a WHERE tenant_id=... clause; PostgreSQL RLS must filter rows
    async with open_rls_session(role="tenant_user", tenant_id=tenant_a_id) as session:
        rows = (await session.execute(text("SELECT tenant_id, event_id FROM usage_events"))).all()
        assert len(rows) == 1
        assert str(rows[0][0]) == str(tenant_a_id)
        assert rows[0][1] == "alpha-evt-1"

        # Attempting raw SQL insert for Tenant B inside Tenant A's RLS session must fail
        with pytest.raises(ProgrammingError):
            await session.execute(
                text(
                    "INSERT INTO usage_events (id, tenant_id, event_id, event_type, quantity, unit, attributes, occurred_at, ingested_at, persisted_at) "
                    "VALUES (gen_random_uuid(), :tid, 'rls-cross-1', 'api.request', 1, 'requests', '{}'::jsonb, now(), now(), now())"
                ),
                {"tid": str(tenant_b_id)},
            )
