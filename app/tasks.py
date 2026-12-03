"""Celery tasks."""

import asyncio
import logging
import random
import uuid
from typing import Any

from celery.exceptions import SoftTimeLimitExceeded
from sqlalchemy import select, update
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
)

logger = logging.getLogger(__name__)

MAX_CORRECTION_RETRIES = 2  # extra LLM attempts after a malformed reply
MAX_TRANSIENT_RETRIES = 5  # re-schedules on 429/5xx/timeouts
BACKOFF_BASE_SECONDS = 2
BACKOFF_CAP_SECONDS = 60
CRM_EVENT = "crm.lead_qualified"


def backoff_with_jitter(retries: int) -> float:
    """Exponential backoff with jitter: half fixed, half random, capped."""
    ceiling = min(BACKOFF_CAP_SECONDS, BACKOFF_BASE_SECONDS * 2**retries)
    return ceiling / 2 + random.uniform(0, ceiling / 2)


@celery_app.task(name="system.ping")
def ping() -> str:
    return "pong"


@celery_app.task(name="leads.qualify", bind=True, max_retries=MAX_TRANSIENT_RETRIES)
def qualify_lead(
    self, tenant_id: str, lead_id: str, correlation_id: str | None = None
) -> str:
    # Tenant is passed explicitly: workers have no HTTP request to read it from.
    tid, lid = uuid.UUID(tenant_id), uuid.UUID(lead_id)
    try:
        return asyncio.run(_qualify(tid, lid))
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
                # Same lead -> same delivery id on every retry (X-Delivery-ID).
                delivery_id=str(uuid.uuid5(lead_id, CRM_EVENT)),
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
    # TODO (step 6): enqueue CRM dispatch for this outbox row.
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
    logger.error(
        "lead dead-lettered lead_id=%s kind=%s", lead_id, details.get("kind")
    )