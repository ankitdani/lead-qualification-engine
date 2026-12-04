"""Chaos & dual-write recovery: malformed LLM output, CRM 503 bursts,
dead-lettering, and recovery of lost hand-offs by the reconciliation sweep."""

import asyncio
from datetime import datetime

from app.celery_app import celery_app
from tests.helpers import (
    align_llm_counter,
    crm_stats,
    insert_lead,
    insert_scored_lead,
    lead_body,
    llm_stats,
    post_webhook,
    wait_for_status,
)


async def test_malformed_llm_output_is_dead_lettered_after_bounded_retries(client):
    body = lead_body(message="Please call me. TRIGGER_MALFORMED_JSON")
    lead_id = (await post_webhook(client, "a", body)).json()["lead_id"]

    lead = await wait_for_status(client, "a", lead_id, {"FAILED_PERMANENT"})

    # 1 attempt + 2 self-correction retries, then DLQ with full diagnostics.
    assert (await llm_stats(client))["calls_by_lead"][lead_id] == 3
    details = lead["error_details"]
    assert details["kind"] == "malformed_output"
    assert [a["attempt"] for a in details["attempts"]] == [1, 2, 3]
    assert all(a["error"] and a["raw"] for a in details["attempts"])
    # Nothing was scored, so nothing may be sent to the CRM.
    assert lead["qualification"] is None
    assert lead["delivery"] is None


async def test_self_correction_and_crm_503_burst_recover(client):
    # Make this lead's first LLM call the mock's malformed 7th call.
    await align_llm_counter(client, next_call_malformed=True)
    lead_id = (await post_webhook(client, "a", lead_body())).json()["lead_id"]

    lead = await wait_for_status(client, "a", lead_id, {"DISPATCHED"})

    # Self-correction: one malformed reply, then a valid one.
    assert (await llm_stats(client))["calls_by_lead"][lead_id] == 2
    assert lead["qualification"]["attempts"] == 2
    assert lead["error_details"] is None

    # CRM: 503, 503, then 200 for the same X-Delivery-ID, with backoff between.
    delivery = lead["delivery"]
    assert delivery["status"] == "DISPATCHED"
    assert delivery["attempts"] == 3
    assert "503" in delivery["last_error"]
    assert (await crm_stats(client))["deliveries"][delivery["delivery_id"]] == {
        "attempts": 3,
        "successes": 1,
    }
    # Two backoff waits (>= 1s and >= 2s with jitter) separate the attempts.
    elapsed = datetime.fromisoformat(delivery["dispatched_at"]) - datetime.fromisoformat(
        delivery["created_at"]
    )
    assert elapsed.total_seconds() >= 2.5


async def test_reconciliation_recovers_lost_handoffs(client, owner_engine, tenant_ids):
    await align_llm_counter(client, next_call_malformed=False)
    tenant = tenant_ids["a"]

    # Crash after the score+outbox commit but before dispatch was enqueued.
    scored = await insert_scored_lead(
        owner_engine, tenant, lead_status="DISPATCH_PENDING", outbox_status="PENDING", stale=True
    )
    # Redis blip at the webhook edge: lead stored, qualification job lost.
    ingested = await insert_lead(owner_engine, tenant, status="INGESTED", stale=True)

    # Beat runs this every RECONCILE_INTERVAL_SECONDS; trigger it now.
    await asyncio.to_thread(celery_app.send_task, "outbox.reconcile")

    for lead_id in (scored, ingested):
        lead = await wait_for_status(client, "a", lead_id, {"DISPATCHED"})
        assert lead["delivery"]["status"] == "DISPATCHED"
    assert lead["qualification"]["score"] is not None


def test_beat_schedules_the_reconciliation_sweep():
    entry = celery_app.conf.beat_schedule["reconcile-stuck-leads"]
    assert entry["task"] == "outbox.reconcile"
