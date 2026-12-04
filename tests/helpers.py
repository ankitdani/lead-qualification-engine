"""Helpers for the live-stack integration tests (real API, Postgres, Redis,
Celery worker and mock services; nothing is mocked in-process)."""

import asyncio
import hashlib
import hmac
import json
import os
import time
import uuid
from typing import Any

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.config import settings
from app.tasks import delivery_id_for

API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000")
MOCK_BASE_URL = settings.MOCK_LLM_URL.rsplit("/mock-llm", 1)[0]

# Matches scripts/seed_tenants.py (run by the migrate service and the fixtures).
TENANTS = {
    "a": {"slug": "tenant-a", "secret": "secret-a", "api_key": "key-a"},
    "b": {"slug": "tenant-b", "secret": "secret-b", "api_key": "key-b"},
}
FINAL_STATUSES = {"DISPATCHED", "DISPATCH_FAILED", "FAILED_PERMANENT"}


def sign(secret: str, body: bytes) -> str:
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def auth(tenant: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {TENANTS[tenant]['api_key']}"}


def lead_body(**overrides: Any) -> bytes:
    payload = {
        "external_lead_id": f"test-{uuid.uuid4().hex[:12]}",
        "email": "jane.doe@acme.test",
        "name": "Jane Doe",
        "company": "Acme Corp",
        "message": "We need pricing for 200 seats and onboarding next month.",
        "source": {"channel": "pytest"},
    }
    payload.update(overrides)
    return json.dumps(payload).encode()


async def post_webhook(
    client: httpx.AsyncClient,
    tenant: str,
    body: bytes,
    idempotency_key: str | None = None,
) -> httpx.Response:
    headers = {
        "Content-Type": "application/json",
        "X-Imperion-Signature": sign(TENANTS[tenant]["secret"], body),
    }
    if idempotency_key:
        headers["X-Idempotency-Key"] = idempotency_key
    return await client.post(
        f"/v1/webhooks/{TENANTS[tenant]['slug']}/leads", content=body, headers=headers
    )


async def get_lead(client: httpx.AsyncClient, tenant: str, lead_id: Any) -> httpx.Response:
    return await client.get(f"/v1/leads/{lead_id}", headers=auth(tenant))


async def wait_for_status(
    client: httpx.AsyncClient,
    tenant: str,
    lead_id: Any,
    statuses: set[str],
    timeout: float = 90.0,
) -> dict[str, Any]:
    """Poll the read API until the lead reaches one of `statuses`."""
    deadline = time.monotonic() + timeout
    last: Any = None
    while time.monotonic() < deadline:
        resp = await get_lead(client, tenant, lead_id)
        if resp.status_code == 200:
            last = resp.json()
            if last["status"] in statuses:
                return last
        else:
            last = (resp.status_code, resp.text)
        await asyncio.sleep(0.5)
    raise AssertionError(f"lead {lead_id} never reached {statuses}; last seen: {last}")


async def llm_stats(client: httpx.AsyncClient) -> dict[str, Any]:
    return (await client.get(f"{MOCK_BASE_URL}/mock-llm/stats")).json()


async def crm_stats(client: httpx.AsyncClient) -> dict[str, Any]:
    return (await client.get(f"{MOCK_BASE_URL}/mock-crm/stats")).json()


async def align_llm_counter(client: httpx.AsyncClient, *, next_call_malformed: bool) -> None:
    """The mock LLM corrupts every 7th call (global counter). Spend dummy
    calls so the next real call is, or is not, one of those."""
    for _ in range(8):
        total = (await llm_stats(client))["total_requests"]
        if ((total + 1) % 7 == 0) == next_call_malformed:
            return
        await client.post(
            f"{MOCK_BASE_URL}/mock-llm/qualify",
            json={"lead_id": "pytest-align", "name": "x", "company": "x",
                  "email": "x@x.test", "message": "align counter"},
        )
    raise AssertionError("could not align the mock LLM counter")


async def insert_lead(
    owner: AsyncEngine,
    tenant_id: uuid.UUID,
    *,
    status: str,
    stale: bool = False,
) -> uuid.UUID:
    """Write a lead directly as the schema owner, bypassing the API, to
    simulate states the pipeline can be left in after a crash."""
    lead_id = uuid.uuid4()
    async with owner.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO leads (id, tenant_id, external_lead_id, name, company, email, "
                "message, raw_payload, status, correlation_id, created_at, updated_at) "
                "VALUES (:id, :tenant_id, :ext, 'Chaos Test', 'Acme Corp', 'chaos@acme.test', "
                "'Need pricing', CAST(:raw AS jsonb), CAST(:status AS lead_status), :cid, "
                "now(), now() - make_interval(mins => :age))"
            ),
            {
                "id": lead_id,
                "tenant_id": tenant_id,
                "ext": f"chaos-{lead_id.hex[:12]}",
                "raw": json.dumps({"seeded_by": "pytest"}),
                "status": status,
                "cid": f"pytest-{lead_id.hex[:8]}",
                "age": 10 if stale else 0,
            },
        )
    return lead_id


async def insert_scored_lead(
    owner: AsyncEngine,
    tenant_id: uuid.UUID,
    *,
    lead_status: str,
    outbox_status: str,
    stale: bool = False,
) -> uuid.UUID:
    """A lead that was scored and has an outbox row, as left by a crash."""
    lead_id = await insert_lead(owner, tenant_id, status=lead_status, stale=stale)
    async with owner.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO qualification_results (id, tenant_id, lead_id, score, tier, "
                "intent_category, reasoning, model, attempts) VALUES (gen_random_uuid(), "
                ":tenant_id, :lead_id, 70, 'WARM', 'pricing', 'seeded by pytest', 'mock-llm', 1)"
            ),
            {"tenant_id": tenant_id, "lead_id": lead_id},
        )
        await conn.execute(
            text(
                "INSERT INTO outbox_events (id, tenant_id, lead_id, event_type, delivery_id, "
                "payload, status, attempts, next_attempt_at) VALUES (gen_random_uuid(), "
                ":tenant_id, :lead_id, 'crm.lead_qualified', :delivery_id, CAST(:payload AS jsonb), "
                "CAST(:status AS outbox_status), 0, now() - make_interval(mins => :age))"
            ),
            {
                "tenant_id": tenant_id,
                "lead_id": lead_id,
                "delivery_id": delivery_id_for(lead_id),
                "payload": json.dumps({"lead_id": str(lead_id), "seeded_by": "pytest"}),
                "status": outbox_status,
                "age": 10 if stale else 0,
            },
        )
    return lead_id
