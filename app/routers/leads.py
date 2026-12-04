"""Tenant-scoped read & replay API.

Isolation comes from Postgres RLS: every query runs in a transaction bound
to the caller's tenant, so another tenant's lead id behaves exactly like an
id that doesn't exist (404). There is deliberately no `WHERE tenant_id = ...`
here: if RLS were misconfigured, the isolation tests would catch it instead
of an application filter hiding the problem.
"""

import base64
import binascii
import logging
from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, select, tuple_, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload
from starlette.concurrency import run_in_threadpool

from app.db import tenant_session
from app.deps import current_tenant_id, tenant_db
from app.logging_config import CORRELATION_HEADER, bind_log_context, correlation_id_var
from app.models import Lead, LeadStatus, LeadTier, OutboxEvent, OutboxStatus, QualificationResult
from app.schemas import DeliveryOut, LeadDetail, LeadOut, LeadPage, ReplayAck
from app.tasks import dispatch_crm, qualify_lead

router = APIRouter(prefix="/v1/leads", tags=["leads"])
logger = logging.getLogger(__name__)


# --- Cursor pagination -------------------------------------------------------
# Keyset on (created_at DESC, id DESC): stable under concurrent inserts and
# O(page) at any depth, unlike OFFSET.

def _encode_cursor(lead: Lead) -> str:
    raw = f"{lead.created_at.isoformat()}|{lead.id}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        created_at, lead_id = raw.split("|", 1)
        return datetime.fromisoformat(created_at), UUID(lead_id)
    except (ValueError, binascii.Error, UnicodeDecodeError) as exc:
        raise HTTPException(status_code=400, detail="Invalid cursor") from exc


@router.get("", response_model=LeadPage)
async def list_leads(
    status: LeadStatus | None = None,
    tier: LeadTier | None = None,
    limit: int = Query(default=20, ge=1, le=100),
    cursor: str | None = None,
    db: AsyncSession = Depends(tenant_db),
) -> LeadPage:
    query = (
        select(Lead)
        .options(selectinload(Lead.qualification))
        .order_by(Lead.created_at.desc(), Lead.id.desc())
        .limit(limit + 1)
    )
    if status is not None:
        query = query.where(Lead.status == status)
    if tier is not None:
        query = query.join(QualificationResult, QualificationResult.lead_id == Lead.id).where(
            QualificationResult.tier == tier
        )
    if cursor:
        created_at, lead_id = _decode_cursor(cursor)
        query = query.where(tuple_(Lead.created_at, Lead.id) < tuple_(created_at, lead_id))

    rows = (await db.execute(query)).scalars().all()
    page = rows[:limit]
    return LeadPage(
        items=[LeadOut.model_validate(lead) for lead in page],
        next_cursor=_encode_cursor(page[-1]) if len(rows) > limit else None,
    )


@router.get("/{lead_id}", response_model=LeadDetail)
async def get_lead(lead_id: UUID, db: AsyncSession = Depends(tenant_db)) -> LeadDetail:
    lead = (
        await db.execute(
            select(Lead).options(selectinload(Lead.qualification)).where(Lead.id == lead_id)
        )
    ).scalar_one_or_none()
    if lead is None:
        raise HTTPException(status_code=404, detail="Lead not found")
    delivery = (
        await db.execute(
            select(OutboxEvent)
            .where(OutboxEvent.lead_id == lead_id)
            .order_by(OutboxEvent.created_at.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    detail = LeadDetail.model_validate(lead)
    detail.delivery = DeliveryOut.model_validate(delivery) if delivery else None
    return detail


@router.post("/{lead_id}/replay", response_model=ReplayAck, status_code=202)
async def replay_lead(
    lead_id: UUID, tenant_id: UUID = Depends(current_tenant_id)
) -> ReplayAck:
    """Re-run the stage that failed.

    * DISPATCH_FAILED  -> outbox row back to PENDING, CRM delivery re-queued
                          (same X-Delivery-ID, so the CRM can still dedupe)
    * FAILED_PERMANENT -> lead back to INGESTED, LLM scoring re-queued
    Anything else is 409: in-flight or finished leads must not be re-sent.
    """
    bind_log_context(lead_id=lead_id)
    # Own transaction (not the tenant_db dependency): the job must only be
    # published after this commit, or the worker could read the old state.
    async with tenant_session(tenant_id) as s:
        lead = (
            await s.execute(select(Lead).where(Lead.id == lead_id).with_for_update())
        ).scalar_one_or_none()
        if lead is None:
            raise HTTPException(status_code=404, detail="Lead not found")

        if lead.status == LeadStatus.DISPATCH_FAILED:
            reset = await s.execute(
                update(OutboxEvent)
                .where(OutboxEvent.lead_id == lead_id, OutboxEvent.status == OutboxStatus.FAILED)
                .values(status=OutboxStatus.PENDING, next_attempt_at=func.now())
            )
            if reset.rowcount == 0:
                raise HTTPException(status_code=409, detail="No failed delivery to replay")
            lead.status = LeadStatus.DISPATCH_PENDING
            task, requeued = dispatch_crm, "dispatch"
        elif lead.status == LeadStatus.FAILED_PERMANENT:
            lead.status = LeadStatus.INGESTED
            lead.error_details = None
            task, requeued = qualify_lead, "qualify"
        else:
            raise HTTPException(
                status_code=409,
                detail=f"Lead is {lead.status.value}; only DISPATCH_FAILED or "
                "FAILED_PERMANENT leads can be replayed",
            )
        new_status = lead.status

    correlation_id = correlation_id_var.get() or str(lead_id)
    try:
        await run_in_threadpool(
            task.apply_async,
            args=[str(tenant_id), str(lead_id)],
            headers={CORRELATION_HEADER: correlation_id},
        )
    except Exception:
        # State is committed; the reconciliation sweep re-enqueues it.
        logger.exception("replay enqueue failed", extra={"event": "lead.replay_enqueue_failed"})
    logger.info("lead replayed", extra={"event": "lead.replayed", "requeued": requeued})
    return ReplayAck(
        lead_id=lead_id, status=new_status, requeued=requeued, correlation_id=correlation_id
    )
