"""Celery tasks."""

import logging

from app.celery_app import celery_app

logger = logging.getLogger(__name__)


@celery_app.task(name="system.ping")
def ping() -> str:
    return "pong"


@celery_app.task(name="leads.qualify")
def qualify_lead(tenant_id: str, lead_id: str, correlation_id: str | None = None) -> None:
    # Tenant is passed explicitly: workers have no HTTP request to read it from.
    # Step 5 replaces this body with the real LLM scoring.
    logger.info(
        "qualify_lead received tenant_id=%s lead_id=%s correlation_id=%s",
        tenant_id, lead_id, correlation_id,
    )