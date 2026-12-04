"""tenant API keys for the read/replay API

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-04

"""
import re
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from app.config import settings

revision: str = "0005"
down_revision: Union[str, None] = "0004"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    role = settings.APP_DB_USER
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", role):
        raise ValueError(f"Unsafe APP_DB_USER: {role!r}")

    # SHA-256 hex of the tenant's API key. Raw keys are never stored.
    op.add_column("tenants", sa.Column("api_key_hash", sa.String(64), nullable=True))
    op.create_unique_constraint("uq_tenants_api_key_hash", "tenants", ["api_key_hash"])

    # Login lookup happens before any tenant context exists, so it needs
    # this narrow SECURITY DEFINER entry point. Returns the tenant id only.
    op.execute(
        """
        CREATE FUNCTION app_tenant_by_api_key(p_key_hash text)
        RETURNS uuid
        LANGUAGE sql STABLE SECURITY DEFINER
        SET search_path = pg_catalog, public
        AS $$
            SELECT t.id FROM public.tenants t WHERE t.api_key_hash = p_key_hash
        $$
        """
    )
    op.execute("REVOKE ALL ON FUNCTION app_tenant_by_api_key(text) FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION app_tenant_by_api_key(text) TO {role}")


def downgrade() -> None:
    op.execute("DROP FUNCTION IF EXISTS app_tenant_by_api_key(text)")
    op.drop_constraint("uq_tenants_api_key_hash", "tenants", type_="unique")
    op.drop_column("tenants", "api_key_hash")
