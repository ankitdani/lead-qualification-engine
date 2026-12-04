"""Celery tasks: LLM qualification, CRM dispatch (outbox), reconciliation.

Tenant context is explicit: every lead task receives `tenant_id` and opens
`tenant_session(tenant_id)`, so the worker is subject to the same RLS
policies as the API. The correlation id travels in the task headers (see
app/celery_app.py) and is sent to the CRM as X-Correlation-ID.
"""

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
from app.db import system_session, tenant_session
from app.llm import MalformedLLMOutput, PermanentLLMError, TransientLLMError, qualify
from app.logging_config import bind_log_context, correlation_id_var
from app.models import Lead, LeadStatus, OutboxEvent, OutboxStatus, QualificationResult, Tenant
from app.services.legacy_processor import build_crm_payload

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
        status, lead_correlation_id = asyncio.run(_qualify(tid, lid))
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
            "transient LLM failure, retry %s in %.1fs: %s", self.request.retries + 1, delay, exc,
            extra={"event": "llm.transient_retry", "retry": self.request.retries + 1,
                   "delay_s": round(delay, 2)},
        )
        raise self.retry(exc=exc, countdown=delay)

    # Jobs re-queued by the sweep carry no header: fall back to the id stored
    # on the lead, so the CRM still receives the original correlation id.
    if not correlation_id_var.get() and lead_correlation_id:
        bind_log_context(correlation_id=lead_correlation_id)

    # Score + outbox row are committed. Hand off to delivery (outside the
    # async code, so this blocking Redis publish never runs on an event loop).
    # If this publish is lost, the reconciliation sweep recovers it.
    if status == LeadStatus.DISPATCH_PENDING.value:
        dispatch_crm.delay(tenant_id, lead_id)
    return status


async def _qualify(tenant_id: uuid.UUID, lead_id: uuid.UUID) -> tuple[str, str | None]:
    # 1) Claim the lead in a SHORT transaction. Never hold a DB transaction
    #    open while waiting on the LLM.
    async with tenant_session(tenant_id) as s:
        lead = (
            await s.execute(select(Lead).where(Lead.id == lead_id).with_for_update())
        ).scalar_one_or_none()
        if lead is None:  # RLS: wrong tenant looks exactly like "doesn't exist"
            logger.error("lead not found", extra={"event": "lead.not_found"})
            return "NOT_FOUND", None
        if lead.status not in (LeadStatus.INGESTED, LeadStatus.SCORING):
            return lead.status.value, lead.correlation_id  # already done (redelivery)
        lead.status = LeadStatus.SCORING
        lead_correlation_id = lead.correlation_id
        lead_input: dict[str, Any] = {
            "lead_id": str(lead.id),
            "name": lead.name,
            "company": lead.company,
            "email": lead.email,
            "message": lead.message,
            "source": lead.source or {},
        }
    logger.info("scoring lead", extra={"event": "lead.scoring"})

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
            logger.warning(
                "malformed LLM output (attempt %s)", attempt,
                extra={"event": "llm.malformed_output", "attempt": attempt},
            )
        except PermanentLLMError as exc:
            await _mark_failed(tenant_id, lead_id, {"kind": "llm_permanent_error", "error": str(exc)})
            return LeadStatus.FAILED_PERMANENT.value, lead_correlation_id
    else:
        await _mark_failed(tenant_id, lead_id, {"kind": "malformed_output", "attempts": errors})
        return LeadStatus.FAILED_PERMANENT.value, lead_correlation_id

    # 3) Transactional outbox: score + outbox row + status in ONE transaction,
    #    so a crash can never leave a scored lead without a pending delivery.
    model_name = settings.LLM_MODEL if settings.OPENAI_API_KEY else "mock-llm"
    qualification = {
        "score": result.score,
        "tier": result.tier.value,
        "intent_category": result.intent_category,
        "reasoning": result.reasoning,
    }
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
                payload=await build_crm_payload(s, lead_id, qualification),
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
    logger.info(
        "lead scored", extra={"event": "lead.scored", "score": result.score,
                              "tier": result.tier.value, "llm_attempts": len(errors) + 1},
    )
    return LeadStatus.DISPATCH_PENDING.value, lead_correlation_id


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
    logger.error(
        "lead dead-lettered: %s", details.get("kind"),
        extra={"event": "lead.dead_lettered", "kind": details.get("kind")},
    )


# --- CRM dispatch ------------------------------------------------------------

class CRMTransientError(Exception):
    """CRM unavailable for now (503, 429, timeout...): retry later."""


@celery_app.task(name="outbox.dispatch_crm", bind=True, max_retries=MAX_DISPATCH_RETRIES)
def dispatch_crm(
    self, tenant_id: str, lead_id: str, correlation_id: str | None = None
) -> str:
    tid, lid = uuid.UUID(tenant_id), uuid.UUID(lead_id)
    try:
        return asyncio.run(_dispatch(tid, lid))
    except (CRMTransientError, SoftTimeLimitExceeded) as exc:
        error = str(exc) or type(exc).__name__
        if self.request.retries >= MAX_DISPATCH_RETRIES:
            asyncio.run(_finish_dispatch(tid, lid, ok=False, error=f"retries exhausted: {error}"))
            return LeadStatus.DISPATCH_FAILED.value
        delay = backoff_with_jitter(self.request.retries)
        asyncio.run(_record_dispatch_retry(tid, lid, error, delay))
        logger.warning(
            "CRM dispatch failed, retry %s in %.1fs: %s", self.request.retries + 1, delay, error,
            extra={"event": "crm.dispatch_retry", "retry": self.request.retries + 1,
                   "delay_s": round(delay, 2)},
        )
        raise self.retry(exc=exc, countdown=delay)


async def _dispatch(tenant_id: uuid.UUID, lead_id: uuid.UUID) -> str:
    # 1) Read the outbox row (short transaction; no DB lock held during HTTP).
    async with tenant_session(tenant_id) as s:
        row = (
            await s.execute(
                select(OutboxEvent, Tenant.crm_webhook_url, Lead.correlation_id)
                .join(Tenant, Tenant.id == OutboxEvent.tenant_id)
                .join(Lead, Lead.id == OutboxEvent.lead_id)
                .where(OutboxEvent.delivery_id == delivery_id_for(lead_id))
            )
        ).first()
        if row is None:
            return "NOT_FOUND"
        event, crm_url, lead_correlation_id = row
        if event.status != OutboxStatus.PENDING:
            return event.status.value  # already delivered/failed: nothing to do
        event.attempts += 1
        attempt = event.attempts
        payload, delivery_id = event.payload, event.delivery_id

    # 2) Deliver. Same X-Delivery-ID on every retry, so the CRM can dedupe.
    correlation_id = correlation_id_var.get() or lead_correlation_id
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
        logger.info(
            "lead dispatched to CRM",
            extra={"event": "crm.dispatched", "attempt": attempt,
                   "crm_status": resp.status_code, "delivery_id": delivery_id},
        )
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
        logger.error(
            "CRM dispatch failed permanently: %s", error,
            extra={"event": "crm.dispatch_failed"},
        )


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
            "reconcile requeued qualify=%s dispatch=%s", len(stuck_leads), len(stuck_dispatches),
            extra={"event": "reconcile.requeued", "requeued_qualify": len(stuck_leads),
                   "requeued_dispatch": len(stuck_dispatches)},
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
