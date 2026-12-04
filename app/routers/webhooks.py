"""POST /v1/webhooks/{tenant_slug}/leads — authenticated, idempotent lead intake."""

import json
import logging
import uuid

from fastapi import APIRouter, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from sqlalchemy import text
from starlette.concurrency import run_in_threadpool

from app.db import system_session, tenant_session
from app.logging_config import CORRELATION_HEADER, bind_log_context, correlation_id_var
from app.schemas import LeadWebhookPayload, WebhookAck
from app.security import verify_signature
from app.services.legacy_processor import ConcurrentWriteError, upsert_lead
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
        logger.warning(
            "webhook rejected", extra={"event": "webhook.rejected", "tenant_slug": tenant_slug}
        )
        raise HTTPException(status_code=401, detail="Invalid or missing signature")
    bind_log_context(tenant_id=tenant.id)

    # 3) Validate the body only after it is authenticated.
    try:
        payload = LeadWebhookPayload.model_validate_json(raw_body)
    except ValidationError as exc:
        raise RequestValidationError(exc.errors()) from exc

    # Set by RequestContextMiddleware from X-Correlation-ID (or generated).
    correlation_id = correlation_id_var.get() or str(uuid.uuid4())

    # 4) Race-free insert: Postgres unique constraints decide the winner.
    try:
        async with tenant_session(tenant.id) as s:
            result = await upsert_lead(
                s,
                tenant_id=tenant.id,
                payload=payload,
                raw_payload=json.loads(raw_body),
                idempotency_key=x_idempotency_key,
                correlation_id=correlation_id,
            )
    except ConcurrentWriteError:
        raise HTTPException(status_code=409, detail="Concurrent write, retry") from None
    bind_log_context(lead_id=result.lead_id)

    if not result.created:
        response.status_code = 200
        logger.info("duplicate webhook", extra={"event": "webhook.duplicate"})
        return WebhookAck(
            lead_id=result.lead_id,
            status=result.status.value,
            duplicate=True,
            correlation_id=correlation_id,
        )

    # 5) Enqueue only for the request that created the lead, and only after
    #    the commit above (so the worker can see the row). Publishing to
    #    Redis is blocking I/O, so it runs off the event loop. The correlation
    #    id travels in the task headers.
    try:
        await run_in_threadpool(
            qualify_lead.apply_async,
            args=[str(tenant.id), str(result.lead_id)],
            headers={CORRELATION_HEADER: correlation_id},
        )
    except Exception:
        # The lead is safely stored as INGESTED; the reconciliation sweep
        # re-enqueues it. Don't fail the webhook.
        logger.exception("enqueue failed", extra={"event": "lead.enqueue_failed"})
    logger.info("lead ingested", extra={"event": "lead.ingested"})
    return WebhookAck(
        lead_id=result.lead_id,
        status=result.status.value,
        duplicate=False,
        correlation_id=correlation_id,
    )
