"""Celery application: Redis broker, safe delivery settings, log context."""

from celery import Celery
from celery.signals import before_task_publish, setup_logging, task_postrun, task_prerun

from app.config import settings
from app.logging_config import (
    CORRELATION_HEADER,
    bind_log_context,
    clear_log_context,
    configure_logging,
    correlation_id_var,
)

celery_app = Celery("imperion", broker=settings.REDIS_URL, include=["app.tasks"])

celery_app.conf.update(
    # Only JSON: never unpickle data from the queue.
    task_serializer="json",
    accept_content=["json"],
    # Ack after the task finishes, so a crashed worker's job is redelivered.
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    # Soft limit raises inside the task (lets it clean up); hard limit kills it.
    task_soft_time_limit=30,
    task_time_limit=60,
    task_ignore_result=True,
    broker_transport_options={"visibility_timeout": 3600},
    broker_connection_retry_on_startup=True,
    timezone="UTC",
    beat_schedule={
        "reconcile-stuck-leads": {
            "task": "outbox.reconcile",
            "schedule": settings.RECONCILE_INTERVAL_SECONDS,
        },
    },
)


@setup_logging.connect
def _configure_logging(**_):
    # Connecting this signal stops Celery from installing its own handlers.
    configure_logging(settings.LOG_LEVEL)


@before_task_publish.connect
def _propagate_correlation_id(headers=None, **_):
    """Copy the current correlation id into the outgoing task's headers, so
    API -> qualify -> dispatch (and every retry) share one id."""
    correlation_id = correlation_id_var.get()
    if headers is not None and correlation_id and not headers.get(CORRELATION_HEADER):
        headers[CORRELATION_HEADER] = correlation_id


@task_prerun.connect
def _bind_task_context(task=None, args=None, kwargs=None, **_):
    clear_log_context()
    request = task.request
    correlation_id = (
        getattr(request, CORRELATION_HEADER, None)
        or (getattr(request, "headers", None) or {}).get(CORRELATION_HEADER)
        or (kwargs or {}).get("correlation_id")
    )
    # Lead tasks take (tenant_id, lead_id, ...) positionally or by keyword.
    ids = dict(zip(("tenant_id", "lead_id"), args or ()))
    ids.update({k: v for k, v in (kwargs or {}).items() if k in ("tenant_id", "lead_id")})
    bind_log_context(correlation_id=correlation_id, **ids)


@task_postrun.connect
def _clear_task_context(**_):
    clear_log_context()
