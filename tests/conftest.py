import asyncio
import time
import uuid

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from scripts.seed_tenants import main as seed_tenants
from tests.helpers import API_BASE_URL, TENANTS


@pytest.fixture(scope="session", autouse=True)
def live_stack() -> None:
    """Seed the demo tenants (idempotent) and wait until the API reports
    Postgres, Redis and a Celery worker as ready."""
    asyncio.run(seed_tenants())
    deadline = time.monotonic() + 90
    last = None
    while time.monotonic() < deadline:
        try:
            resp = httpx.get(f"{API_BASE_URL}/health/ready", timeout=5)
            if resp.status_code == 200:
                return
            last = resp.text
        except httpx.HTTPError as exc:
            last = repr(exc)
        time.sleep(1)
    pytest.fail(f"stack never became ready: {last}")


@pytest.fixture
async def client():
    async with httpx.AsyncClient(base_url=API_BASE_URL, timeout=30) as c:
        yield c


@pytest.fixture
async def owner_engine():
    """Schema owner (superuser): bypasses RLS. Used only to arrange/inspect."""
    engine = create_async_engine(settings.MIGRATIONS_DATABASE_URL, poolclass=NullPool)
    yield engine
    await engine.dispose()


@pytest.fixture
async def app_engine():
    """The runtime application role, subject to RLS."""
    engine = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    yield engine
    await engine.dispose()


@pytest.fixture
async def tenant_ids(owner_engine) -> dict[str, uuid.UUID]:
    async with owner_engine.connect() as conn:
        rows = await conn.execute(text("SELECT slug, id FROM tenants"))
        by_slug = dict(rows.all())
    return {key: by_slug[t["slug"]] for key, t in TENANTS.items()}
