"""Request/response models for the HTTP API."""

from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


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