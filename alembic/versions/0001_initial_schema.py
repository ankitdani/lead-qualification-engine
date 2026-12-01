"""initial tenant-scoped schema

Revision ID: 0001
Revises:
Create Date: 2026-12-01

"""
from typing import Sequence, Union

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

LEAD_STATUS = (
    "INGESTED",
    "SCORING",
    "SCORED",
    "DISPATCH_PENDING",
    "DISPATCHED",
    "DISPATCH_FAILED",
    "FAILED_PERMANENT",
)
LEAD_TIER = ("HOT", "WARM", "COLD")
OUTBOX_STATUS = ("PENDING", "DISPATCHED", "FAILED")


def _ts(name: str, nullable: bool = False, default: bool = True) -> sa.Column:
    return sa.Column(
        name,
        sa.DateTime(timezone=True),
        server_default=sa.text("now()") if default else None,
        nullable=nullable,
    )


def _tenant_fk() -> sa.Column:
    return sa.Column(
        "tenant_id",
        postgresql.UUID(as_uuid=True),
        sa.ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
    )


def _lead_fk(**kw) -> sa.Column:
    return sa.Column(
        "lead_id",
        postgresql.UUID(as_uuid=True),
        sa.ForeignKey("leads.id", ondelete="CASCADE"),
        nullable=False,
        **kw,
    )


def upgrade() -> None:
    op.create_table(
        "tenants",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("slug", sa.String(100), nullable=False, unique=True),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("webhook_secret", sa.String(255), nullable=False),
        sa.Column("crm_webhook_url", sa.String(500), nullable=True),
        _ts("created_at"),
        _ts("updated_at"),
    )

    op.create_table(
        "leads",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        _tenant_fk(),
        sa.Column("external_lead_id", sa.String(255), nullable=False),
        sa.Column("idempotency_key", sa.String(255), nullable=True),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("company", sa.String(255), nullable=False),
        sa.Column("email", sa.String(255), nullable=False),
        sa.Column("message", sa.Text(), nullable=False),
        sa.Column("source", postgresql.JSONB(), nullable=True),
        sa.Column("raw_payload", postgresql.JSONB(), nullable=False),
        sa.Column(
            "status", sa.Enum(*LEAD_STATUS, name="lead_status"), nullable=False
        ),
        sa.Column("correlation_id", sa.String(100), nullable=True),
        _ts("created_at"),
        _ts("updated_at"),
        sa.UniqueConstraint(
            "tenant_id", "external_lead_id", name="uq_leads_tenant_external_lead_id"
        ),
        sa.UniqueConstraint(
            "tenant_id", "idempotency_key", name="uq_leads_tenant_idempotency_key"
        ),
    )
    op.create_index(
        "ix_leads_tenant_status_created",
        "leads",
        ["tenant_id", "status", "created_at"],
    )

    op.create_table(
        "lead_notes",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        _tenant_fk(),
        _lead_fk(),
        sa.Column("content", sa.Text(), nullable=False),
        _ts("created_at"),
    )
    op.create_index("ix_lead_notes_lead_id", "lead_notes", ["lead_id"])

    op.create_table(
        "qualification_results",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        _tenant_fk(),
        _lead_fk(unique=True),
        sa.Column("score", sa.Integer(), nullable=False),
        sa.Column("tier", sa.Enum(*LEAD_TIER, name="lead_tier"), nullable=False),
        sa.Column("intent_category", sa.String(100), nullable=False),
        sa.Column("reasoning", sa.String(250), nullable=False),
        sa.Column("model", sa.String(100), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        _ts("created_at"),
        sa.CheckConstraint(
            "score BETWEEN 0 AND 100", name="ck_qualification_score_range"
        ),
        sa.CheckConstraint(
            "char_length(reasoning) <= 250", name="ck_qualification_reasoning_len"
        ),
    )

    op.create_table(
        "outbox_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        _tenant_fk(),
        _lead_fk(),
        sa.Column("event_type", sa.String(100), nullable=False),
        sa.Column("delivery_id", sa.String(255), nullable=False, unique=True),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column(
            "status", sa.Enum(*OUTBOX_STATUS, name="outbox_status"), nullable=False
        ),
        sa.Column("attempts", sa.Integer(), nullable=False),
        _ts("next_attempt_at"),
        sa.Column("last_error", sa.Text(), nullable=True),
        _ts("dispatched_at", nullable=True, default=False),
        _ts("created_at"),
        _ts("updated_at"),
    )
    op.create_index("ix_outbox_events_lead_id", "outbox_events", ["lead_id"])
    op.create_index(
        "ix_outbox_status_next_attempt",
        "outbox_events",
        ["status", "next_attempt_at"],
    )


def downgrade() -> None:
    op.drop_table("outbox_events")
    op.drop_table("qualification_results")
    op.drop_table("lead_notes")
    op.drop_table("leads")
    op.drop_table("tenants")
    bind = op.get_bind()
    for name in ("outbox_status", "lead_tier", "lead_status"):
        sa.Enum(name=name).drop(bind, checkfirst=True)
