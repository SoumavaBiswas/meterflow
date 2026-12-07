import pytest


@pytest.mark.asyncio
async def test_cross_tenant_query_param_and_header_tampering_rejected(client, seeded_fixtures):
    headers_a = {"Authorization": f"Bearer {seeded_fixtures['token_a']}"}
    tenant_b_id = str(seeded_fixtures["tenant_b"].id)

    # Manipulated query parameter tenant_id=<other_tenant>
    for endpoint in [
        f"/api/v1/tenant/overview?tenant_id={tenant_b_id}",
        f"/api/v1/tenant/analytics?tenant_id={tenant_b_id}",
        f"/api/v1/tenant/events?tenant_id={tenant_b_id}",
        f"/api/v1/tenant/ingestion?tenant_id={tenant_b_id}",
        f"/api/v1/tenant/api-keys?tenant_id={tenant_b_id}",
        f"/api/v1/tenant/account?tenant_id={tenant_b_id}",
    ]:
        resp = await client.get(endpoint, headers=headers_a)
        assert resp.status_code == 403, f"Expected 403 for {endpoint}, got {resp.status_code}"

    # Manipulated X-Tenant-ID header
    tampered_headers = {**headers_a, "X-Tenant-ID": tenant_b_id}
    resp_hdr = await client.get("/api/v1/tenant/events", headers=tampered_headers)
    assert resp_hdr.status_code == 403


@pytest.mark.asyncio
async def test_cross_tenant_url_resource_id_isolation(client, seeded_fixtures):
    headers_a = {"Authorization": f"Bearer {seeded_fixtures['token_a']}"}
    ev_b_id = str(seeded_fixtures["ev_b"].id)
    key_b_id = str(seeded_fixtures["key_b"].id)
    key_b_prefix = seeded_fixtures["key_b"].key_prefix

    # Tenant A cannot view Tenant B's event detail by UUID
    resp_ev = await client.get(f"/api/v1/tenant/events/{ev_b_id}", headers=headers_a)
    assert resp_ev.status_code == 404

    # Tenant A cannot revoke Tenant B's API key even knowing key_id and prefix
    resp_key = await client.post(
        f"/api/v1/tenant/api-keys/{key_b_id}/revoke",
        headers=headers_a,
        json={"confirm_prefix": key_b_prefix},
    )
    assert resp_key.status_code == 404


@pytest.mark.asyncio
async def test_cross_tenant_request_body_tampering_rejected(client, seeded_fixtures):
    headers_a = {"Authorization": f"Bearer {seeded_fixtures['token_a']}"}
    tenant_b_id = str(seeded_fixtures["tenant_b"].id)

    # Manipulated body tenant_id on API key creation
    resp_create = await client.post(
        "/api/v1/tenant/api-keys",
        headers=headers_a,
        json={"name": "Hijacked Key", "tenant_id": tenant_b_id},
    )
    assert resp_create.status_code == 403

    # Manipulated body tenant_id on ingestion using Tenant A's API key
    resp_ingest_batch = await client.post(
        "/api/v1/ingest/events",
        headers={"X-API-Key": seeded_fixtures["raw_key_a"]},
        json={
            "tenant_id": tenant_b_id,
            "events": [
                {
                    "event_id": "spoof-1",
                    "event_type": "api.request",
                    "quantity": 1,
                    "unit": "requests",
                    "occurred_at": "2026-12-07T10:00:00Z",
                }
            ],
        },
    )
    assert resp_ingest_batch.status_code == 403

    resp_ingest_item = await client.post(
        "/api/v1/ingest/events",
        headers={"X-API-Key": seeded_fixtures["raw_key_a"]},
        json={
            "events": [
                {
                    "event_id": "spoof-2",
                    "event_type": "api.request",
                    "quantity": 1,
                    "unit": "requests",
                    "occurred_at": "2026-12-07T10:00:00Z",
                    "tenant_id": tenant_b_id,
                }
            ]
        },
    )
    assert resp_ingest_item.status_code == 403


@pytest.mark.asyncio
async def test_tenant_queries_strictly_scoped_to_authenticated_tenant(client, seeded_fixtures):
    headers_a = {"Authorization": f"Bearer {seeded_fixtures['token_a']}"}

    events_resp = await client.get("/api/v1/tenant/events", headers=headers_a)
    assert events_resp.status_code == 200
    items = events_resp.json()["items"]
    assert len(items) == 1
    assert items[0]["event_id"] == "alpha-evt-1"
    assert items[0]["tenant_id"] == str(seeded_fixtures["tenant_a"].id)

    ing_resp = await client.get("/api/v1/tenant/ingestion", headers=headers_a)
    assert ing_resp.status_code == 200
    records = ing_resp.json()["records"]
    assert all(r["tenant_id"] == str(seeded_fixtures["tenant_a"].id) for r in records)
    assert not any(r["event_id"] == "beta-evt-1" for r in records)

    keys_resp = await client.get("/api/v1/tenant/api-keys", headers=headers_a)
    assert keys_resp.status_code == 200
    keys = keys_resp.json()
    assert len(keys) == 1
    assert keys[0]["tenant_id"] == str(seeded_fixtures["tenant_a"].id)
