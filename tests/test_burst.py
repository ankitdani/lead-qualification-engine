"""Concurrency burst: 30 identical webhooks fired in parallel."""

import asyncio
import json
import uuid

from sqlalchemy import text

from tests.helpers import align_llm_counter, crm_stats, lead_body, llm_stats, post_webhook, wait_for_status

BURST = 30


async def test_burst_creates_one_lead_one_llm_call_one_crm_dispatch(
    client, owner_engine, tenant_ids
):
    # Keep the mock's "every 7th call is malformed" rule out of this test.
    await align_llm_counter(client, next_call_malformed=False)

    body = lead_body()
    external_lead_id = json.loads(body)["external_lead_id"]
    idempotency_key = f"idem-{uuid.uuid4()}"

    responses = await asyncio.gather(
        *(post_webhook(client, "a", body, idempotency_key) for _ in range(BURST))
    )

    # Exactly one request created the lead; every duplicate got a clean 200.
    codes = [r.status_code for r in responses]
    assert codes.count(202) == 1, codes
    assert codes.count(200) == BURST - 1, codes
    acks = [r.json() for r in responses]
    assert {a["lead_id"] for a in acks} == {acks[0]["lead_id"]}
    assert sum(a["duplicate"] for a in acks) == BURST - 1
    lead_id = acks[0]["lead_id"]

    lead = await wait_for_status(client, "a", lead_id, {"DISPATCHED"})

    async with owner_engine.connect() as conn:
        lead_rows = (
            await conn.execute(
                text("SELECT count(*) FROM leads WHERE tenant_id = :t AND external_lead_id = :e"),
                {"t": tenant_ids["a"], "e": external_lead_id},
            )
        ).scalar_one()
        outbox_rows = (
            await conn.execute(
                text("SELECT count(*) FROM outbox_events WHERE lead_id = :l"), {"l": lead_id}
            )
        ).scalar_one()
    assert lead_rows == 1
    assert outbox_rows == 1

    # One qualification job -> one LLM call for this lead.
    assert (await llm_stats(client))["calls_by_lead"][lead_id] == 1
    assert lead["qualification"]["attempts"] == 1

    # One CRM delivery: the mock answers 503, 503, then 200 for a delivery id,
    # so exactly 3 attempts and 1 success means no duplicate CRM creation.
    delivery = (await crm_stats(client))["deliveries"][lead["delivery"]["delivery_id"]]
    assert delivery == {"attempts": 3, "successes": 1}
