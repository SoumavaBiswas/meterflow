import pytest
from sqlalchemy import select

from app.database import open_rls_session
from app.models import ApiKey


@pytest.mark.asyncio
async def test_api_key_lifecycle_one_time_secret_and_revocation(client, seeded_fixtures):
    headers_a = {"Authorization": f"Bearer {seeded_fixtures['token_a']}"}

    # Create API key
    create_resp = await client.post(
        "/api/v1/tenant/api-keys",
        headers=headers_a,
        json={"name": "CI Pipeline Key"},
    )
    assert create_resp.status_code == 201
    created = create_resp.json()
    raw_secret = created["raw_key"]
    assert raw_secret.startswith("mf_live_")
    key_id = created["id"]
    key_prefix = created["key_prefix"]

    # Verify DB stores only SHA-256 hash, never plaintext
    async with open_rls_session(
        role="tenant_user", tenant_id=seeded_fixtures["tenant_a"].id
    ) as session:
        db_key = (
            await session.execute(select(ApiKey).where(ApiKey.id == created["id"]))
        ).scalar_one()
        assert db_key.key_hash != raw_secret
        assert len(db_key.key_hash) == 64

    # List keys does not expose raw_key
    list_resp = await client.get("/api/v1/tenant/api-keys", headers=headers_a)
    assert list_resp.status_code == 200
    assert all("raw_key" not in item for item in list_resp.json())

    # Ingestion with newly created API key works
    ingest_resp = await client.post(
        "/api/v1/ingest/events",
        headers={"X-API-Key": raw_secret},
        json={
            "events": [
                {
                    "event_id": "ci-evt-1",
                    "event_type": "api.request",
                    "quantity": 15,
                    "unit": "requests",
                    "attributes": {"env": "ci"},
                    "occurred_at": "2026-12-07T11:00:00Z",
                }
            ]
        },
    )
    assert ingest_resp.status_code == 202
    assert ingest_resp.json()["persisted"] == 1

    # Revoke safeguard: wrong confirm_prefix rejected
    bad_revoke = await client.post(
        f"/api/v1/tenant/api-keys/{key_id}/revoke",
        headers=headers_a,
        json={"confirm_prefix": "wrong_prefix"},
    )
    assert bad_revoke.status_code == 400

    # Valid revocation succeeds
    ok_revoke = await client.post(
        f"/api/v1/tenant/api-keys/{key_id}/revoke",
        headers=headers_a,
        json={"confirm_prefix": key_prefix},
    )
    assert ok_revoke.status_code == 200
    assert ok_revoke.json()["is_revoked"] is True

    # Revoked API key is rejected for ingestion
    post_revoke_ingest = await client.post(
        "/api/v1/ingest/events",
        headers={"X-API-Key": raw_secret},
        json={
            "events": [
                {
                    "event_id": "ci-evt-2",
                    "event_type": "api.request",
                    "quantity": 5,
                    "unit": "requests",
                    "occurred_at": "2026-12-07T11:05:00Z",
                }
            ]
        },
    )
    assert post_revoke_ingest.status_code == 401
