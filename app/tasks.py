"""Celery tasks."""

import asyncio
import logging
import random
import uuid
from datetime import timedelta
from typing import Any

import httpx
from celery.exceptions import SoftTimeLimitExceeded
from sqlalchemy import func, select, text, update
from sqlalchemy.dialects.postgresql import insert

from app.celery_app import celery_app
from app.config import settings
from app.db import tenant_session
from app.llm import (
    MalformedLLMOutput,
    PermanentLLMError,
    TransientLLMError,
    qualify,
)
from app.models import (
    Lead,
    LeadStatus,
    OutboxEvent,
    OutboxStatus,
    QualificationResult,
    Tenant,
)
from app.db import system_session, tenant_session

logger = logging.getLogger(__name__)

MAX_CORRECTION_RETRIES = 2  # extra LLM attempts after a malformed reply
MAX_TRANSIENT_RETRIES = 5  # re-schedules on 429/5xx/timeouts
MAX_DISPATCH_RETRIES = 8  # CRM delivery re-schedules before DISPATCH_FAILED
BACKOFF_BASE_SECONDS = 2
BACKOFF_CAP_SECONDS = 60
CRM_EVENT = "crm.lead_qualified"
CRM_TRANSIENT_STATUS = {408, 425, 429, 500, 502, 503, 504}


def backoff_with_jitter(retries: int) -> float:
    """Exponential backoff with jitter: half fixed, half random, capped."""
    ceiling = min(BACKOFF_CAP_SECONDS, BACKOFF_BASE_SECONDS * 2**retries)
    return ceiling / 2 + random.uniform(0, ceiling / 2)


def delivery_id_for(lead_id: uuid.UUID) -> str:
    """Deterministic: the same lead always gets the same X-Delivery-ID."""
    return str(uuid.uuid5(lead_id, CRM_EVENT))


@celery_app.task(name="system.ping")
def ping() -> str:
    return "pong"


# --- LLM qualification -------------------------------------------------------

@celery_app.task(name="leads.qualify", bind=True, max_retries=MAX_TRANSIENT_RETRIES)
def qualify_lead(
    self, tenant_id: str, lead_id: str, correlation_id: str | None = None
) -> str:
    # Tenant is passed explicitly: workers have no HTTP request to read it from.
    tid, lid = uuid.UUID(tenant_id), uuid.UUID(lead_id)
    try:
        status = asyncio.run(_qualify(tid, lid))
    except (TransientLLMError, SoftTimeLimitExceeded) as exc:
        if self.request.retries >= MAX_TRANSIENT_RETRIES:
            asyncio.run(
                _mark_failed(tid, lid, {
                    "kind": "transient_retries_exhausted",
                    "error": str(exc) or type(exc).__name__,
                    "retries": self.request.retries,
                })
            )
            return LeadStatus.FAILED_PERMANENT.value
        delay = backoff_with_jitter(self.request.retries)
        logger.warning(
            "transient LLM failure lead_id=%s retry=%s in %.1fs: %s",
            lead_id, self.request.retries + 1, delay, exc,
        )
        raise self.retry(exc=exc, countdown=delay)

    # Score + outbox row are committed. Hand off to delivery (outside the
    # async code, so this blocking Redis publish never runs on an event loop).
    # If this publish is lost, the reconciliation sweep (part 2) recovers it.
    if status == LeadStatus.DISPATCH_PENDING.value:
        dispatch_crm.delay(tenant_id, lead_id, correlation_id)
    return status


async def _qualify(tenant_id: uuid.UUID, lead_id: uuid.UUID) -> str:
    # 1) Claim the lead in a SHORT transaction. Never hold a DB transaction
    #    open while waiting on the LLM.
    async with tenant_session(tenant_id) as s:
        lead = (
            await s.execute(select(Lead).where(Lead.id == lead_id).with_for_update())
        ).scalar_one_or_none()
        if lead is None:  # RLS: wrong tenant looks exactly like "doesn't exist"
            logger.error("lead not found lead_id=%s tenant_id=%s", lead_id, tenant_id)
            return "NOT_FOUND"
        if lead.status not in (LeadStatus.INGESTED, LeadStatus.SCORING):
            return lead.status.value  # already done (redelivered/duplicate job)
        lead.status = LeadStatus.SCORING
        external_lead_id = lead.external_lead_id
        lead_input: dict[str, Any] = {
            "lead_id": str(lead.id),
            "name": lead.name,
            "company": lead.company,
            "email": lead.email,
            "message": lead.message,
            "source": lead.source or {},
        }

    # 2) LLM call with bounded self-correction for malformed output.
    correction: str | None = None
    errors: list[dict[str, Any]] = []
    for attempt in range(1, MAX_CORRECTION_RETRIES + 2):
        try:
            result = await qualify(lead_input, correction)
            break
        except MalformedLLMOutput as exc:
            errors.append({"attempt": attempt, "error": exc.error, "raw": exc.raw})
            correction = exc.error
        except PermanentLLMError as exc:
            await _mark_failed(tenant_id, lead_id, {"kind": "llm_permanent_error", "error": str(exc)})
            return LeadStatus.FAILED_PERMANENT.value
    else:
        await _mark_failed(tenant_id, lead_id, {"kind": "malformed_output", "attempts": errors})
        return LeadStatus.FAILED_PERMANENT.value

    # 3) Transactional outbox: score + outbox row + status in ONE transaction,
    #    so a crash can never leave a scored lead without a pending delivery.
    model_name = settings.LLM_MODEL if settings.OPENAI_API_KEY else "mock-llm"
    async with tenant_session(tenant_id) as s:
        await s.execute(
            insert(QualificationResult)
            .values(
                id=uuid.uuid4(),
                tenant_id=tenant_id,
                lead_id=lead_id,
                score=result.score,
                tier=result.tier,
                intent_category=result.intent_category,
                reasoning=result.reasoning,
                model=model_name,
                attempts=len(errors) + 1,
            )
            .on_conflict_do_nothing(index_elements=["lead_id"])
        )
        await s.execute(
            insert(OutboxEvent)
            .values(
                id=uuid.uuid4(),
                tenant_id=tenant_id,
                lead_id=lead_id,
                event_type=CRM_EVENT,
                delivery_id=delivery_id_for(lead_id),
                payload={
                    "lead_id": str(lead_id),
                    "external_lead_id": external_lead_id,
                    "tenant_id": str(tenant_id),
                    **{k: lead_input[k] for k in ("name", "company", "email", "message")},
                    "qualification": {
                        "score": result.score,
                        "tier": result.tier.value,
                        "intent_category": result.intent_category,
                        "reasoning": result.reasoning,
                    },
                },
                status=OutboxStatus.PENDING,
                attempts=0,
            )
            .on_conflict_do_nothing(index_elements=["delivery_id"])
        )
        await s.execute(
            update(Lead)
            .where(Lead.id == lead_id)
            .values(status=LeadStatus.DISPATCH_PENDING)
        )
    return LeadStatus.DISPATCH_PENDING.value


async def _mark_failed(
    tenant_id: uuid.UUID, lead_id: uuid.UUID, details: dict[str, Any]
) -> None:
    """Dead-letter: park the lead with full diagnostics for a human to inspect."""
    async with tenant_session(tenant_id) as s:
        await s.execute(
            update(Lead)
            .where(Lead.id == lead_id)
            .values(status=LeadStatus.FAILED_PERMANENT, error_details=details)
        )
    logger.error("lead dead-lettered lead_id=%s kind=%s", lead_id, details.get("kind"))


# --- CRM dispatch ------------------------------------------------------------

class CRMTransientError(Exception):
    """CRM unavailable for now (503, 429, timeout...): retry later."""


@celery_app.task(name="outbox.dispatch_crm", bind=True, max_retries=MAX_DISPATCH_RETRIES)
def dispatch_crm(
    self, tenant_id: str, lead_id: str, correlation_id: str | None = None
) -> str:
    tid, lid = uuid.UUID(tenant_id), uuid.UUID(lead_id)
    try:
        return asyncio.run(_dispatch(tid, lid, correlation_id))
    except (CRMTransientError, SoftTimeLimitExceeded) as exc:
        error = str(exc) or type(exc).__name__
        if self.request.retries >= MAX_DISPATCH_RETRIES:
            asyncio.run(_finish_dispatch(tid, lid, ok=False, error=f"retries exhausted: {error}"))
            return LeadStatus.DISPATCH_FAILED.value
        delay = backoff_with_jitter(self.request.retries)
        asyncio.run(_record_dispatch_retry(tid, lid, error, delay))
        logger.warning(
            "CRM dispatch failed lead_id=%s retry=%s in %.1fs: %s",
            lead_id, self.request.retries + 1, delay, error,
        )
        raise self.retry(exc=exc, countdown=delay)


async def _dispatch(
    tenant_id: uuid.UUID, lead_id: uuid.UUID, correlation_id: str | None
) -> str:
    # 1) Read the outbox row (short transaction; no DB lock held during HTTP).
    async with tenant_session(tenant_id) as s:
        row = (
            await s.execute(
                select(OutboxEvent, Tenant.crm_webhook_url)
                .join(Tenant, Tenant.id == OutboxEvent.tenant_id)
                .where(OutboxEvent.delivery_id == delivery_id_for(lead_id))
            )
        ).first()
        if row is None:
            return "NOT_FOUND"
        event, crm_url = row
        if event.status != OutboxStatus.PENDING:
            return event.status.value  # already delivered/failed: nothing to do
        event.attempts += 1
        payload, delivery_id = event.payload, event.delivery_id

    # 2) Deliver. Same X-Delivery-ID on every retry, so the CRM can dedupe.
    headers = {"X-Delivery-ID": delivery_id}
    if correlation_id:
        headers["X-Correlation-ID"] = correlation_id
    try:
        async with httpx.AsyncClient(timeout=settings.CRM_TIMEOUT_SECONDS) as client:
            resp = await client.post(crm_url or settings.MOCK_CRM_URL, json=payload, headers=headers)
    except httpx.TransportError as exc:
        raise CRMTransientError(f"{type(exc).__name__}: {exc}") from exc

    # 3) Record the outcome.
    if resp.status_code in CRM_TRANSIENT_STATUS:
        raise CRMTransientError(f"CRM HTTP {resp.status_code}")
    if resp.is_success or resp.status_code == 409:
        # 409 = CRM already has this delivery id: an earlier attempt landed.
        await _finish_dispatch(tenant_id, lead_id, ok=True)
        return LeadStatus.DISPATCHED.value
    await _finish_dispatch(
        tenant_id, lead_id, ok=False, error=f"CRM HTTP {resp.status_code}: {resp.text[:300]}"
    )
    return LeadStatus.DISPATCH_FAILED.value


async def _record_dispatch_retry(
    tenant_id: uuid.UUID, lead_id: uuid.UUID, error: str, delay: float
) -> None:
    async with tenant_session(tenant_id) as s:
        await s.execute(
            update(OutboxEvent)
            .where(
                OutboxEvent.delivery_id == delivery_id_for(lead_id),
                OutboxEvent.status == OutboxStatus.PENDING,
            )
            .values(
                last_error=error[:1000],
                next_attempt_at=func.now() + timedelta(seconds=delay),
            )
        )


async def _finish_dispatch(
    tenant_id: uuid.UUID, lead_id: uuid.UUID, ok: bool, error: str | None = None
) -> None:
    """Outbox row and lead status change together, in one transaction."""
    outbox_values: dict[str, Any] = {
        "status": OutboxStatus.DISPATCHED if ok else OutboxStatus.FAILED,
    }
    if ok:
        outbox_values["dispatched_at"] = func.now()
    else:
        outbox_values["last_error"] = (error or "")[:1000]
    async with tenant_session(tenant_id) as s:
        await s.execute(
            update(OutboxEvent)
            .where(OutboxEvent.delivery_id == delivery_id_for(lead_id))
            .values(**outbox_values)
        )
        await s.execute(
            update(Lead)
            .where(Lead.id == lead_id)
            .values(status=LeadStatus.DISPATCHED if ok else LeadStatus.DISPATCH_FAILED)
        )
    if not ok:
        logger.error("CRM dispatch failed permanently lead_id=%s: %s", lead_id, error)



# --- Reconciliation sweep (Celery Beat) --------------------------------------

@celery_app.task(name="outbox.reconcile")
def reconcile() -> dict[str, int]:
    """Re-enqueue leads stuck past their SLA. Safe to over-trigger: both
    tasks check the current status first, and CRM dedupes on X-Delivery-ID."""
    stuck_leads, stuck_dispatches = asyncio.run(_find_stuck())
    for tenant_id, lead_id in stuck_leads:
        qualify_lead.delay(str(tenant_id), str(lead_id))
    for tenant_id, lead_id in stuck_dispatches:
        dispatch_crm.delay(str(tenant_id), str(lead_id))
    if stuck_leads or stuck_dispatches:
        logger.warning(
            "reconcile requeued qualify=%s dispatch=%s",
            len(stuck_leads), len(stuck_dispatches),
        )
    return {"requeued_qualify": len(stuck_leads), "requeued_dispatch": len(stuck_dispatches)}


async def _find_stuck() -> tuple[list[tuple], list[tuple]]:
    # No tenant context here: only the narrow SECURITY DEFINER functions
    # can see across tenants, and they return ids only.
    async with system_session() as s:
        leads = (
            await s.execute(
                text("SELECT tenant_id, lead_id FROM app_stuck_leads(:age)"),
                {"age": timedelta(seconds=settings.LEAD_STUCK_SLA_SECONDS)},
            )
        ).all()
        dispatches = (
            await s.execute(
                text("SELECT tenant_id, lead_id FROM app_stuck_dispatches(:age)"),
                {"age": timedelta(seconds=settings.DISPATCH_STUCK_SLA_SECONDS)},
            )
        ).all()
    return [tuple(r) for r in leads], [tuple(r) for r in dispatches]