"""add app_stuck_leads() for the reconciliation sweep

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-04

"""
import re
from typing import Sequence, Union

from alembic import op
from app.config import settings

revision: str = "0004"
down_revision: Union[str, None] = "0003"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    role = settings.APP_DB_USER
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", role):
        raise ValueError(f"Unsafe APP_DB_USER: {role!r}")

    # Leads that were never scored: enqueue lost, or worker died mid-scoring.
    # Returns ids only; the sweep re-enters each tenant's RLS context.
    op.execute(
        """
        CREATE FUNCTION app_stuck_leads(p_older_than interval, p_limit int DEFAULT 100)
        RETURNS TABLE (tenant_id uuid, lead_id uuid)
        LANGUAGE sql STABLE SECURITY DEFINER
        SET search_path = pg_catalog, public
        AS $$
            SELECT l.tenant_id, l.id
            FROM public.leads l
            WHERE l.status IN ('INGESTED', 'SCORING')
              AND l.updated_at < now() - p_older_than
            ORDER BY l.updated_at
            LIMIT p_limit
        $$
        """
    )
    op.execute("REVOKE ALL ON FUNCTION app_stuck_leads(interval, int) FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION app_stuck_leads(interval, int) TO {role}")


def downgrade() -> None:
    op.execute("DROP FUNCTION IF EXISTS app_stuck_leads(interval, int)")