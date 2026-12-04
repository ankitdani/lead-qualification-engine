"""Tenant-scoped FastAPI dependencies for the read/replay API."""

import hashlib
from collections.abc import AsyncIterator
from uuid import UUID

from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import system_session, tenant_session
from app.logging_config import bind_log_context

_bearer = HTTPBearer(auto_error=False)


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=401,
        detail="Invalid or missing API key",
        headers={"WWW-Authenticate": "Bearer"},
    )


async def current_tenant_id(
    creds: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> UUID:
    """Resolve `Authorization: Bearer <key>` to a tenant id (401 otherwise).

    Only the SHA-256 of the key is stored, so the lookup compares hashes;
    a guessed key reveals nothing about which tenants exist.
    """
    if creds is None or not creds.credentials:
        raise _unauthorized()
    async with system_session() as s:
        tenant_id = (
            await s.execute(
                text("SELECT app_tenant_by_api_key(:h)"),
                {"h": hash_api_key(creds.credentials)},
            )
        ).scalar_one_or_none()
    if tenant_id is None:
        raise _unauthorized()
    bind_log_context(tenant_id=tenant_id)
    return tenant_id


async def tenant_db(
    tenant_id: UUID = Depends(current_tenant_id),
) -> AsyncIterator[AsyncSession]:
    """One transaction per request, with RLS bound to the caller's tenant.

    For reads only: it commits after the endpoint returns, so an endpoint
    that must enqueue work *after* its commit opens `tenant_session` itself.
    """
    async with tenant_session(tenant_id) as session:
        yield session
