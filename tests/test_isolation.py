"""Cross-tenant isolation: through the API and directly against Postgres RLS."""

import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from tests.helpers import (
    FINAL_STATUSES,
    auth,
    get_lead,
    insert_lead,
    lead_body,
    post_webhook,
    wait_for_status,
)


async def _all_lead_ids(client, tenant: str) -> set[str]:
    ids: set[str] = set()
    cursor = None
    while True:
        params = {"limit": 100, **({"cursor": cursor} if cursor else {})}
        resp = await client.get("/v1/leads", params=params, headers=auth(tenant))
        assert resp.status_code == 200, resp.text
        page = resp.json()
        ids |= {item["id"] for item in page["items"]}
        cursor = page["next_cursor"]
        if not cursor:
            return ids


async def test_tenant_a_cannot_list_fetch_or_replay_tenant_b_leads(client):
    resp_a = await post_webhook(client, "a", lead_body())
    resp_b = await post_webhook(client, "b", lead_body())
    assert resp_a.status_code == 202 and resp_b.status_code == 202
    lead_a, lead_b = resp_a.json()["lead_id"], resp_b.json()["lead_id"]

    # Fetch: B's lead is visible to B, and to A it is indistinguishable
    # from a lead that does not exist.
    assert (await get_lead(client, "b", lead_b)).status_code == 200
    cross = await get_lead(client, "a", lead_b)
    missing = await get_lead(client, "a", uuid.uuid4())
    assert cross.status_code == 404
    assert cross.json() == missing.json()

    # List: A sees its own lead and never B's (walk every page).
    a_ids = await _all_lead_ids(client, "a")
    assert lead_a in a_ids
    assert lead_b not in a_ids
    assert lead_a not in await _all_lead_ids(client, "b")

    # Replay (mutation): same 404, and B's lead is untouched.
    replay = await client.post(f"/v1/leads/{lead_b}/replay", headers=auth("a"))
    assert replay.status_code == 404

    # No key / unknown key.
    assert (await client.get("/v1/leads")).status_code == 401
    assert (
        await client.get("/v1/leads", headers={"Authorization": "Bearer not-a-key"})
    ).status_code == 401

    # Let the background pipeline settle so later tests see a quiet mock LLM.
    for tenant, lead_id in (("a", lead_a), ("b", lead_b)):
        await wait_for_status(client, tenant, lead_id, FINAL_STATUSES)


async def test_rls_blocks_raw_queries_without_tenant_context(
    app_engine, owner_engine, tenant_ids
):
    lead_b = await insert_lead(owner_engine, tenant_ids["b"], status="DISPATCHED")

    async with owner_engine.connect() as conn:
        assert (await conn.execute(text("SELECT count(*) FROM leads"))).scalar_one() > 0

    # Application role, no app.current_tenant_id: every tenant table is empty.
    async with app_engine.connect() as conn:
        for table in ("tenants", "leads", "lead_notes", "qualification_results", "outbox_events"):
            count = (await conn.execute(text(f"SELECT count(*) FROM {table}"))).scalar_one()
            assert count == 0, f"{table} leaked {count} rows without tenant context"

    # Writes without tenant context are rejected by the policy's WITH CHECK.
    with pytest.raises(DBAPIError, match="row-level security"):
        async with app_engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO leads (id, tenant_id, external_lead_id, name, company, email, "
                    "message, raw_payload, status) VALUES (gen_random_uuid(), :t, 'rls-probe', "
                    "'x', '', 'x@x.test', '', CAST('{}' AS jsonb), 'INGESTED')"
                ),
                {"t": tenant_ids["b"]},
            )

    # Bound to tenant A: B's row can be neither read nor modified.
    async with app_engine.begin() as conn:
        await conn.execute(
            text("SELECT set_config('app.current_tenant_id', :t, true)"),
            {"t": str(tenant_ids["a"])},
        )
        seen = await conn.execute(text("SELECT count(*) FROM leads WHERE id = :id"), {"id": lead_b})
        assert seen.scalar_one() == 0
        updated = await conn.execute(
            text("UPDATE leads SET name = 'tampered' WHERE id = :id"), {"id": lead_b}
        )
        assert updated.rowcount == 0

    # The context is transaction-scoped (SET LOCAL semantics): gone afterwards.
    async with app_engine.connect() as conn:
        assert (await conn.execute(text("SELECT count(*) FROM leads"))).scalar_one() == 0

    async with owner_engine.connect() as conn:
        name = (
            await conn.execute(text("SELECT name FROM leads WHERE id = :id"), {"id": lead_b})
        ).scalar_one()
    assert name == "Chaos Test"
