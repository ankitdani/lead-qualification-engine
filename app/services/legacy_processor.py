"""Lead persistence and CRM payload construction (audited legacy module).

The original `process_legacy_lead_forward()` parsed the webhook, looked the
tenant up, upserted the lead, committed, then POSTed to the CRM inline with
`requests`. ARCHITECTURE.md ("Legacy processor audit") lists every defect.
Its responsibilities are kept, fixed, and wired into the new architecture:

* payload parsing       -> `LeadWebhookPayload` (validated by the webhook router)
* tenant lookup         -> resolved by the router via `app_resolve_tenant` + HMAC;
                           here the tenant comes from the RLS-bound session
* lead upsert           -> `upsert_lead()`: race-free, tenant-scoped, idempotent,
                           never commits (the caller owns the transaction)
* outbound CRM payload  -> `build_crm_payload()`: same contract (incl. notes),
                           written into the transactional outbox by the worker
* CRM forwarding        -> moved to `app.tasks.dispatch_crm` (async httpx,
                           X-Delivery-ID, retries with backoff, outbox status)

This module performs no network I/O and no commits.
"""

import logging
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import and_, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Lead, LeadNote, LeadStatus
from app.schemas import LeadWebhookPayload

logger = logging.getLogger(__name__)


class ConcurrentWriteError(Exception):
    """A conflicting insert won the race and then rolled back; client should retry."""


@dataclass(frozen=True)
class UpsertResult:
    lead_id: UUID
    status: LeadStatus
    created: bool


async def upsert_lead(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    payload: LeadWebhookPayload,
    raw_payload: dict[str, Any],
    idempotency_key: str | None,
    correlation_id: str | None,
) -> UpsertResult:
    """Insert the lead once; duplicates return the existing row unchanged.

    Must run inside `tenant_session(tenant_id)`: RLS rejects rows for any
    other tenant. Postgres unique constraints decide the winner under
    concurrency (INSERT ... ON CONFLICT DO NOTHING), so 50 parallel copies
    produce exactly one row and no IntegrityError.
    """
    new_id = (
        await session.execute(
            insert(Lead)
            .values(
                id=uuid4(),
                tenant_id=tenant_id,
                external_lead_id=payload.external_lead_id,
                idempotency_key=idempotency_key,
                name=payload.name,
                company=payload.company,
                email=payload.email,
                message=payload.message,
                source=payload.source,
                raw_payload=raw_payload,
                status=LeadStatus.INGESTED,
                correlation_id=correlation_id,
            )
            .on_conflict_do_nothing()
            .returning(Lead.id)
        )
    ).scalar_one_or_none()
    if new_id is not None:
        return UpsertResult(new_id, LeadStatus.INGESTED, created=True)

    # Duplicate: return the existing lead; never overwrite it with replayed data.
    match = and_(Lead.tenant_id == tenant_id, Lead.external_lead_id == payload.external_lead_id)
    if idempotency_key:
        match = or_(
            match, and_(Lead.tenant_id == tenant_id, Lead.idempotency_key == idempotency_key)
        )
    existing = (await session.execute(select(Lead.id, Lead.status).where(match).limit(1))).first()
    if existing is None:
        raise ConcurrentWriteError()
    return UpsertResult(existing.id, existing.status, created=False)


async def build_crm_payload(
    session: AsyncSession, lead_id: UUID, qualification: dict[str, Any]
) -> dict[str, Any]:
    """The body POSTed to the tenant's CRM (stored in the outbox row).

    Notes are loaded with an explicit query inside the caller's open
    transaction; touching `lead.notes` lazily in async code is what crashed
    the legacy version.
    """
    lead = (await session.execute(select(Lead).where(Lead.id == lead_id))).scalar_one()
    notes = (
        await session.execute(
            select(LeadNote.content)
            .where(LeadNote.lead_id == lead_id)
            .order_by(LeadNote.created_at)
        )
    ).scalars().all()
    return {
        "lead_id": str(lead.id),
        "external_lead_id": lead.external_lead_id,
        "tenant_id": str(lead.tenant_id),
        "name": lead.name,
        "company": lead.company,
        "email": lead.email,
        "message": lead.message,
        "source": lead.source or {},
        "notes": list(notes),
        "qualification": qualification,
    }
