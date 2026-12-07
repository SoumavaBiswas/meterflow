import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.database import AdminMigrationSessionLocal


@pytest.mark.asyncio
async def test_login_and_role_profiles(client, seeded_fixtures):
    # Admin login
    resp = await client.post(
        "/api/v1/auth/login",
        json={"email": "admin.test@meterflow.local", "password": "TestAdminPass!123"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["user"]["role"] == "platform_admin"
    assert data["user"]["tenant_id"] is None

    # Tenant user login
    resp_t = await client.post(
        "/api/v1/auth/login",
        json={"email": "alice@alpha.local", "password": "TenantPass!123"},
    )
    assert resp_t.status_code == 200
    tdata = resp_t.json()
    assert tdata["user"]["role"] == "tenant_user"
    assert tdata["user"]["tenant_id"] == str(seeded_fixtures["tenant_a"].id)

    # Wrong password rejected
    bad = await client.post(
        "/api/v1/auth/login",
        json={"email": "alice@alpha.local", "password": "WrongPassword"},
    )
    assert bad.status_code == 401


@pytest.mark.asyncio
async def test_unauthenticated_access_blocked(client):
    for path in ["/api/v1/tenant/overview", "/api/v1/admin/overview", "/api/v1/auth/me"]:
        resp = await client.get(path)
        assert resp.status_code == 401


@pytest.mark.asyncio
async def test_tenant_user_blocked_from_all_admin_endpoints(client, seeded_fixtures):
    headers = {"Authorization": f"Bearer {seeded_fixtures['token_a']}"}
    tenant_b_id = str(seeded_fixtures["tenant_b"].id)

    admin_gets = [
        "/api/v1/admin/overview",
        "/api/v1/admin/tenants",
        f"/api/v1/admin/tenants/{tenant_b_id}/usage",
        "/api/v1/admin/events",
        "/api/v1/admin/system-health",
        "/api/v1/admin/kafka",
        "/api/v1/admin/api-keys",
        "/api/v1/admin/users",
        "/api/v1/admin/audit-logs",
    ]
    for path in admin_gets:
        resp = await client.get(path, headers=headers)
        assert resp.status_code == 403, f"Expected 403 for {path}, got {resp.status_code}"

    # Tenant user cannot create/update tenants or invoke Performance Lab
    assert (
        await client.post(
            "/api/v1/admin/tenants",
            headers=headers,
            json={"name": "Rogue", "slug": "rogue-tenant", "plan": "free"},
        )
    ).status_code == 403
    assert (
        await client.patch(
            f"/api/v1/admin/tenants/{tenant_b_id}",
            headers=headers,
            json={"plan": "free"},
        )
    ).status_code == 403
    assert (
        await client.post(
            "/api/v1/admin/performance/run",
            headers=headers,
            json={"event_count": 10},
        )
    ).status_code == 403


@pytest.mark.asyncio
async def test_platform_admin_blocked_from_tenant_only_routes(client, seeded_fixtures):
    headers = {"Authorization": f"Bearer {seeded_fixtures['admin_token']}"}
    resp = await client.get("/api/v1/tenant/overview", headers=headers)
    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_api_key_and_jwt_auth_paths_kept_separate(client, seeded_fixtures):
    # JWT cannot be used for machine-to-machine ingestion
    resp_jwt_ingest = await client.post(
        "/api/v1/ingest/events",
        headers={"Authorization": f"Bearer {seeded_fixtures['token_a']}"},
        json={
            "events": [
                {
                    "event_id": "jwt-attempt-1",
                    "event_type": "api.request",
                    "quantity": 1,
                    "unit": "requests",
                    "occurred_at": "2026-12-07T10:00:00Z",
                }
            ]
        },
    )
    assert resp_jwt_ingest.status_code == 401

    # API key cannot be used for dashboard access
    resp_key_dash = await client.get(
        "/api/v1/tenant/overview",
        headers={"X-API-Key": seeded_fixtures["raw_key_a"]},
    )
    assert resp_key_dash.status_code == 401


@pytest.mark.asyncio
async def test_database_role_tenant_invariant_enforced(seeded_fixtures):
    async with AdminMigrationSessionLocal() as session:
        with pytest.raises(IntegrityError):
            await session.execute(
                text(
                    "INSERT INTO users (id, email, full_name, password_hash, role, tenant_id, is_active) "
                    "VALUES (gen_random_uuid(), 'bad@local', 'Bad', 'hash', 'tenant_user', NULL, true)"
                )
            )
        await session.rollback()

        with pytest.raises(IntegrityError):
            await session.execute(
                text(
                    "INSERT INTO users (id, email, full_name, password_hash, role, tenant_id, is_active) "
                    "VALUES (gen_random_uuid(), 'bad2@local', 'Bad2', 'hash', 'platform_admin', :tid, true)"
                ),
                {"tid": str(seeded_fixtures["tenant_a"].id)},
            )
        await session.rollback()
