"""Database engine and tenant-scoped session helpers.

The app connects as a non-superuser role, so every query is filtered by the
RLS policies in alembic/versions/0002_row_level_security.py. A session only
sees a tenant's rows inside `tenant_session(...)`, which sets
`app.current_tenant_id` with transaction scope (equivalent to SET LOCAL).
"""
from sqlalchemy.pool import NullPool
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings

engine = create_async_engine(
    settings.DATABASE_URL,
    pool_pre_ping=True,
    **({"poolclass": NullPool} if settings.DB_USE_NULLPOOL else {}),
)
SessionLocal = async_sessionmaker(engine, expire_on_commit=False)


@asynccontextmanager
async def tenant_session(tenant_id: UUID) -> AsyncIterator[AsyncSession]:
    """Yield a session inside one transaction bound to `tenant_id`.

    The transaction commits when the block exits normally and rolls back on
    error. Do not call `session.commit()` inside the block: the tenant setting
    is transaction-scoped and would be gone for any statement after it.
    """
    async with SessionLocal() as session:
        async with session.begin():
            await session.execute(
                text("SELECT set_config('app.current_tenant_id', :tid, true)"),
                {"tid": str(tenant_id)},
            )
            yield session


@asynccontextmanager
async def system_session() -> AsyncIterator[AsyncSession]:
    """Session with no tenant context.

    RLS hides every tenant-owned row here; use it only to call the
    SECURITY DEFINER entry points (app_resolve_tenant, app_stuck_dispatches).
    """
    async with SessionLocal() as session:
        async with session.begin():
            yield session
