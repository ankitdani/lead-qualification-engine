"""Request/response models for the HTTP API."""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.models import LeadStatus, LeadTier, OutboxStatus


class LeadWebhookPayload(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="allow")

    external_lead_id: str = Field(min_length=1, max_length=255)
    email: str = Field(min_length=3, max_length=255, pattern=r"^[^@\s]+@[^@\s]+$")
    name: str = Field(default="", max_length=255)
    company: str = Field(default="", max_length=255)
    message: str = Field(default="", max_length=10_000)
    source: dict[str, Any] | None = None


class WebhookAck(BaseModel):
    lead_id: UUID
    status: str
    duplicate: bool
    correlation_id: str


class QualificationOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    score: int
    tier: LeadTier
    intent_category: str
    reasoning: str
    model: str
    attempts: int


class DeliveryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    delivery_id: str
    status: OutboxStatus
    attempts: int
    last_error: str | None
    next_attempt_at: datetime
    dispatched_at: datetime | None
    created_at: datetime


class LeadOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    external_lead_id: str
    name: str
    company: str
    email: str
    message: str
    source: dict[str, Any] | None
    status: LeadStatus
    correlation_id: str | None
    error_details: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime
    qualification: QualificationOut | None = None


class LeadDetail(LeadOut):
    delivery: DeliveryOut | None = None


class LeadPage(BaseModel):
    items: list[LeadOut]
    next_cursor: str | None = Field(
        default=None, description="Pass as ?cursor= to fetch the next page; null on the last page."
    )


class ReplayAck(BaseModel):
    lead_id: UUID
    status: LeadStatus
    requeued: str = Field(description='"dispatch" (CRM delivery) or "qualify" (LLM scoring)')
    correlation_id: str
