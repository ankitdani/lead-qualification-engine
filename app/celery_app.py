"""Celery application: Redis broker, safe delivery settings."""

from celery import Celery

from app.config import settings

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