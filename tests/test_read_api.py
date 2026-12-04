"""Read & replay API: pagination, filters, replay semantics, health."""

import httpx

from tests.helpers import (
    API_BASE_URL,
    auth,
    insert_scored_lead,
    wait_for_status,
)


async def test_cursor_pagination_is_stable_and_disjoint(client):
    first = (await client.get("/v1/leads", params={"limit": 2}, headers=auth("a"))).json()
    assert len(first["items"]) == 2 and first["next_cursor"]
    second = (
        await client.get(
            "/v1/leads", params={"limit": 2, "cursor": first["next_cursor"]}, headers=auth("a")
        )
    ).json()
    first_ids = {i["id"] for i in first["items"]}
    assert first_ids.isdisjoint({i["id"] for i in second["items"]})
    stamps = [i["created_at"] for i in first["items"] + second["items"]]
    assert stamps == sorted(stamps, reverse=True)

    bad = await client.get("/v1/leads", params={"cursor": "garbage"}, headers=auth("a"))
    assert bad.status_code == 400


async def test_status_and_tier_filters(client):
    resp = await client.get(
        "/v1/leads", params={"status": "DISPATCHED", "limit": 50}, headers=auth("a")
    )
    items = resp.json()["items"]
    assert items and all(i["status"] == "DISPATCHED" for i in items)

    resp = await client.get("/v1/leads", params={"tier": "HOT", "limit": 50}, headers=auth("a"))
    items = resp.json()["items"]
    assert items and all(i["qualification"]["tier"] == "HOT" for i in items)

    invalid = await client.get("/v1/leads", params={"status": "NOPE"}, headers=auth("a"))
    assert invalid.status_code == 422


async def test_replay_redelivers_a_failed_dispatch(client, owner_engine, tenant_ids):
    lead_id = await insert_scored_lead(
        owner_engine, tenant_ids["a"], lead_status="DISPATCH_FAILED", outbox_status="FAILED"
    )

    resp = await client.post(f"/v1/leads/{lead_id}/replay", headers=auth("a"))
    assert resp.status_code == 202, resp.text
    assert resp.json()["requeued"] == "dispatch"
    assert resp.json()["status"] == "DISPATCH_PENDING"

    lead = await wait_for_status(client, "a", lead_id, {"DISPATCHED"})
    assert lead["delivery"]["status"] == "DISPATCHED"

    # Finished leads cannot be replayed again; other tenants get 404.
    again = await client.post(f"/v1/leads/{lead_id}/replay", headers=auth("a"))
    assert again.status_code == 409
    other = await client.post(f"/v1/leads/{lead_id}/replay", headers=auth("b"))
    assert other.status_code == 404


async def test_health_ready_checks_dependencies_and_correlation_header(client):
    resp = await client.get("/health/ready")
    assert resp.status_code == 200
    assert resp.json()["checks"] == {"postgres": "ok", "redis": "ok", "celery_worker": "ok"}

    echoed = await client.get("/health", headers={"X-Correlation-ID": "trace-123"})
    assert echoed.headers["X-Correlation-ID"] == "trace-123"


def test_webhook_rejects_bad_signatures():
    body = b'{"external_lead_id": "sig-test", "email": "a@b.test"}'
    with httpx.Client(base_url=API_BASE_URL) as c:
        missing = c.post("/v1/webhooks/tenant-a/leads", content=body)
        wrong = c.post(
            "/v1/webhooks/tenant-a/leads", content=body,
            headers={"X-Imperion-Signature": "sha256=" + "0" * 64},
        )
        unknown = c.post(
            "/v1/webhooks/no-such-tenant/leads", content=body,
            headers={"X-Imperion-Signature": "sha256=" + "0" * 64},
        )
    assert missing.status_code == wrong.status_code == unknown.status_code == 401
    assert wrong.json() == unknown.json()
