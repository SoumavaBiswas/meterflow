import pytest


@pytest.mark.asyncio
async def test_admin_tenant_management_safeguards_and_audit_logs(client, seeded_fixtures):
    admin_headers = {"Authorization": f"Bearer {seeded_fixtures['admin_token']}"}

    # Create tenant
    create_resp = await client.post(
        "/api/v1/admin/tenants",
        headers=admin_headers,
        json={"name": "Delta Compute", "slug": "delta-compute", "plan": "pro"},
    )
    assert create_resp.status_code == 201
    tenant_id = create_resp.json()["id"]

    # Suspending without confirm_slug fails safeguard
    bad_suspend = await client.patch(
        f"/api/v1/admin/tenants/{tenant_id}",
        headers=admin_headers,
        json={"status": "suspended"},
    )
    assert bad_suspend.status_code == 400

    # Suspending with confirm_slug succeeds
    ok_suspend = await client.patch(
        f"/api/v1/admin/tenants/{tenant_id}",
        headers=admin_headers,
        json={"status": "suspended", "confirm_slug": "delta-compute"},
    )
    assert ok_suspend.status_code == 200
    assert ok_suspend.json()["status"] == "suspended"

    # Admin inspects Tenant B usage -> audited
    usage_resp = await client.get(
        f"/api/v1/admin/tenants/{seeded_fixtures['tenant_b'].id}/usage",
        headers=admin_headers,
    )
    assert usage_resp.status_code == 200
    assert usage_resp.json()["total_events"] == 1

    # Admin runs Performance Lab simulation
    perf_resp = await client.post(
        "/api/v1/admin/performance/run",
        headers=admin_headers,
        json={
            "target_tenant_id": str(seeded_fixtures["tenant_a"].id),
            "event_count": 10,
            "failure_rate": 0.2,
        },
    )
    assert perf_resp.status_code == 200
    perf_data = perf_resp.json()
    assert perf_data["events_requested"] == 10
    assert perf_data["events_persisted"] + perf_data["events_failed"] == 10

    # Verify audit trail recorded inspections & mutations
    audit_resp = await client.get("/api/v1/admin/audit-logs", headers=admin_headers)
    assert audit_resp.status_code == 200
    actions = [log["action"] for log in audit_resp.json()]
    assert "create_tenant" in actions
    assert "update_tenant" in actions
    assert "inspect_tenant_usage" in actions
    assert "run_performance_simulation" in actions
