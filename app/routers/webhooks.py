"""POST /v1/webhooks/{tenant_slug}/leads — authenticated, idempotent lead intake."""

import json
import uuid
import logging

from fastapi import APIRouter, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from sqlalchemy import or_, select, text
from sqlalchemy.dialects.postgresql import insert
from starlette.concurrency import run_in_threadpool

from app.db import system_session, tenant_session
from app.models import Lead, LeadStatus
from app.schemas import LeadWebhookPayload, WebhookAck
from app.security import verify_signature
from app.tasks import qualify_lead

router = APIRouter(prefix="/v1/webhooks", tags=["webhooks"])

logger = logging.getLogger(__name__)

@router.post("/{tenant_slug}/leads", response_model=WebhookAck, status_code=202)
async def ingest_lead(
    tenant_slug: str,
    request: Request,
    response: Response,
    x_imperion_signature: str | None = Header(default=None),
    x_idempotency_key: str | None = Header(default=None, max_length=255),
    x_correlation_id: str | None = Header(default=None, max_length=100),
) -> WebhookAck:
    # Sign-check the exact bytes received, before any parsing.
    raw_body = await request.body()

    # 1) Resolve tenant. No tenant context exists yet, so use the
    #    SECURITY DEFINER function instead of reading the tenants table.
    async with system_session() as s:
        tenant = (
            await s.execute(
                text("SELECT id, webhook_secret FROM app_resolve_tenant(:slug)"),
                {"slug": tenant_slug},
            )
        ).first()

    # 2) Same 401 for unknown tenant and bad signature, so callers
    #    can't discover which tenant slugs exist.
    if tenant is None or not verify_signature(
        tenant.webhook_secret, raw_body, x_imperion_signature
    ):
        raise HTTPException(status_code=401, detail="Invalid or missing signature")

    # 3) Validate the body only after it is authenticated.
    try:
        payload = LeadWebhookPayload.model_validate_json(raw_body)
    except ValidationError as exc:
        raise RequestValidationError(exc.errors()) from exc

    correlation_id = x_correlation_id or str(uuid.uuid4())

    # 4) Race-free insert: Postgres unique constraints decide the winner.
    #    50 concurrent duplicates -> exactly 1 row; the rest get nothing back.
    async with tenant_session(tenant.id) as s:
        new_id = (
            await s.execute(
                insert(Lead)
                .values(
                    id=uuid.uuid4(),
                    tenant_id=tenant.id,
                    external_lead_id=payload.external_lead_id,
                    idempotency_key=x_idempotency_key,
                    name=payload.name,
                    company=payload.company,
                    email=payload.email,
                    message=payload.message,
                    source=payload.source,
                    raw_payload=json.loads(raw_body),
                    status=LeadStatus.INGESTED,
                    correlation_id=correlation_id,
                )
                .on_conflict_do_nothing()
                .returning(Lead.id)
            )
        ).scalar_one_or_none()

        if new_id is None:
            match = Lead.external_lead_id == payload.external_lead_id
            if x_idempotency_key:
                match = or_(match, Lead.idempotency_key == x_idempotency_key)
            existing = (
                await s.execute(select(Lead.id, Lead.status).where(match).limit(1))
            ).first()
            if existing is None:  # conflicting txn rolled back; client should retry
                raise HTTPException(status_code=409, detail="Concurrent write, retry")

    if new_id is None:
        response.status_code = 200
        return WebhookAck(
            lead_id=existing.id,
            status=existing.status.value,
            duplicate=True,
            correlation_id=correlation_id,
        )

    # Enqueue only for the request that created the lead, and only after the
    # commit above (so the worker can see the row). Sending to Redis is
    # blocking network I/O, so run it off the event loop.
    try:
        await run_in_threadpool(
            qualify_lead.apply_async,
            kwargs={
                "tenant_id": str(tenant.id),
                "lead_id": str(new_id),
                "correlation_id": correlation_id,
            },
        )
    except Exception:
        # The lead is safely stored as INGESTED; the reconciliation sweep
        # (step 6) will re-enqueue it. Don't fail the webhook.
        logger.exception("enqueue failed lead_id=%s", new_id)
    return WebhookAck(
        lead_id=new_id,
        status=LeadStatus.INGESTED.value,
        duplicate=False,
        correlation_id=correlation_id,
    )