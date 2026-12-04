import asyncio

import redis.asyncio as aioredis
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy import text
from starlette.concurrency import run_in_threadpool

from app.celery_app import celery_app
from app.config import settings
from app.db import engine
from app.logging_config import RequestContextMiddleware, configure_logging
from app.routers import leads, webhooks

configure_logging(settings.LOG_LEVEL)

app = FastAPI(
    title="Imperion Lead Ingestion & Qualification API",
    version="1.0.0",
)
app.add_middleware(RequestContextMiddleware)
app.include_router(webhooks.router)
app.include_router(leads.router)

READY_CHECK_TIMEOUT_SECONDS = 3.0


@app.get("/health")
async def health() -> dict[str, str]:
    """Liveness: the process is up. Does not touch dependencies."""
    return {"status": "ok"}


async def _check_postgres() -> None:
    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))


async def _check_redis() -> None:
    client = aioredis.from_url(
        settings.REDIS_URL, socket_connect_timeout=2, socket_timeout=2
    )
    try:
        await client.ping()
    finally:
        await client.aclose()


async def _check_celery_worker() -> None:
    # Broadcast ping over the broker; blocking, so run it in a thread.
    replies = await run_in_threadpool(celery_app.control.ping, timeout=1.0)
    if not replies:
        raise RuntimeError("no Celery worker replied to ping")


async def _run_check(check) -> str:
    try:
        await asyncio.wait_for(check(), timeout=READY_CHECK_TIMEOUT_SECONDS)
        return "ok"
    except Exception as exc:  # report, don't raise: the endpoint returns 503
        return f"error: {type(exc).__name__}: {exc}"[:200]


@app.get("/health/ready")
async def ready() -> JSONResponse:
    """Readiness: Postgres, Redis and at least one Celery worker respond."""
    names = ("postgres", "redis", "celery_worker")
    results = await asyncio.gather(
        _run_check(_check_postgres), _run_check(_check_redis), _run_check(_check_celery_worker)
    )
    checks = dict(zip(names, results))
    ok = all(result == "ok" for result in results)
    return JSONResponse(
        status_code=200 if ok else 503,
        content={"status": "ready" if ok else "not_ready", "checks": checks},
    )
