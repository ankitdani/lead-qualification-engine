"""enforce tenant isolation with Row-Level Security

Creates the non-superuser application role, enables + forces RLS on every
tenant-owned table, and adds two narrow SECURITY DEFINER entry points for the
code paths that legitimately run before a tenant context exists.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-01

"""
import re
from typing import Sequence, Union

from alembic import op
from app.config import settings

revision: str = "0002"
down_revision: Union[str, None] = "0001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# (table, tenant column) — tenants is keyed by its own id.
RLS_TABLES = (
    ("tenants", "id"),
    ("leads", "tenant_id"),
    ("lead_notes", "tenant_id"),
    ("qualification_results", "tenant_id"),
    ("outbox_events", "tenant_id"),
)
READ_WRITE_TABLES = ("leads", "lead_notes", "qualification_results", "outbox_events")


def _app_role() -> str:
    role = settings.APP_DB_USER
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", role):
        raise ValueError(f"Unsafe APP_DB_USER: {role!r}")
    return role


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def upgrade() -> None:
    role = _app_role()
    password = _sql_literal(settings.APP_DB_PASSWORD)

    # Role is cluster-wide: create once, keep its password in sync with .env.
    op.execute(
        f"""
        DO $$
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN
                CREATE ROLE {role} LOGIN NOSUPERUSER NOBYPASSRLS
                    NOCREATEDB NOCREATEROLE PASSWORD {password};
            ELSE
                ALTER ROLE {role} LOGIN NOSUPERUSER NOBYPASSRLS
                    NOCREATEDB NOCREATEROLE PASSWORD {password};
            END IF;
        END
        $$;
        """
    )
    op.execute(f"GRANT USAGE ON SCHEMA public TO {role}")
    op.execute(f"GRANT SELECT ON tenants TO {role}")
    op.execute(
        f"GRANT SELECT, INSERT, UPDATE, DELETE ON {', '.join(READ_WRITE_TABLES)} TO {role}"
    )

    # NULL when unset or empty -> policies match zero rows (fail closed).
    op.execute(
        """
        CREATE FUNCTION app_current_tenant_id() RETURNS uuid
        LANGUAGE sql STABLE
        AS $$ SELECT NULLIF(current_setting('app.current_tenant_id', true), '')::uuid $$
        """
    )

    for table, column in RLS_TABLES:
        op.execute(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY")
        op.execute(
            f"""
            CREATE POLICY tenant_isolation ON {table}
                USING ({column} = app_current_tenant_id())
                WITH CHECK ({column} = app_current_tenant_id())
            """
        )

    # Webhook edge: resolve slug -> tenant before any tenant context exists.
    op.execute(
        """
        CREATE FUNCTION app_resolve_tenant(p_slug text)
        RETURNS TABLE (id uuid, webhook_secret text, crm_webhook_url text)
        LANGUAGE sql STABLE SECURITY DEFINER
        SET search_path = pg_catalog, public
        AS $$
            SELECT t.id, t.webhook_secret::text, t.crm_webhook_url::text
            FROM public.tenants t
            WHERE t.slug = p_slug
        $$
        """
    )
    # Celery Beat reconciliation: find overdue outbox rows across tenants
    # (ids only); the sweep then re-enters each tenant's RLS context.
    op.execute(
        """
        CREATE FUNCTION app_stuck_dispatches(p_older_than interval, p_limit int DEFAULT 100)
        RETURNS TABLE (tenant_id uuid, lead_id uuid, outbox_id uuid)
        LANGUAGE sql STABLE SECURITY DEFINER
        SET search_path = pg_catalog, public
        AS $$
            SELECT o.tenant_id, o.lead_id, o.id
            FROM public.outbox_events o
            WHERE o.status = 'PENDING'
              AND o.next_attempt_at < now() - p_older_than
            ORDER BY o.next_attempt_at
            LIMIT p_limit
        $$
        """
    )
    for fn in ("app_resolve_tenant(text)", "app_stuck_dispatches(interval, int)"):
        op.execute(f"REVOKE ALL ON FUNCTION {fn} FROM PUBLIC")
        op.execute(f"GRANT EXECUTE ON FUNCTION {fn} TO {role}")


def downgrade() -> None:
    role = _app_role()
    op.execute("DROP FUNCTION IF EXISTS app_stuck_dispatches(interval, int)")
    op.execute("DROP FUNCTION IF EXISTS app_resolve_tenant(text)")
    for table, _ in RLS_TABLES:
        op.execute(f"DROP POLICY IF EXISTS tenant_isolation ON {table}")
        op.execute(f"ALTER TABLE {table} NO FORCE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE {table} DISABLE ROW LEVEL SECURITY")
    op.execute("DROP FUNCTION IF EXISTS app_current_tenant_id()")
    # Removes this role's grants in this database, then the role itself.
    op.execute(
        f"""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN
                DROP OWNED BY {role};
                DROP ROLE {role};
            END IF;
        END
        $$;
        """
    )
