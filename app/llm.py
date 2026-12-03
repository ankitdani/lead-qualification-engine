"""LLM lead qualification client: local mock (default) or OpenAI-compatible API."""

import json
from typing import Any

import httpx
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from app.config import settings
from app.models import LeadTier

# Upstream errors worth retrying later (rate limit / gateway problems).
TRANSIENT_STATUS = {429, 502, 503, 504}

SYSTEM_PROMPT = (
    "You qualify B2B sales leads. Reply with ONLY a JSON object with keys: "
    '"score" (integer 0-100), "tier" ("HOT", "WARM" or "COLD"), '
    '"intent_category" (short snake_case string), '
    '"reasoning" (string, at most 250 characters).'
)


class QualificationOutput(BaseModel):
    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    score: int = Field(ge=0, le=100)
    tier: LeadTier
    intent_category: str = Field(min_length=1, max_length=100)
    reasoning: str = Field(min_length=1, max_length=250)


class TransientLLMError(Exception):
    """Retry later with backoff: 429, 502/503/504, timeouts, network errors."""


class PermanentLLMError(Exception):
    """Retrying won't help: bad API key, bad request, etc."""


class MalformedLLMOutput(Exception):
    """Reply was not valid JSON or did not match the schema."""

    def __init__(self, error: str, raw: str):
        super().__init__(error)
        self.error = error[:1000]
        self.raw = raw[:2000]


def parse_output(raw: str) -> QualificationOutput:
    try:
        return QualificationOutput.model_validate_json(raw)
    except ValidationError as exc:  # covers broken JSON and wrong fields
        raise MalformedLLMOutput(str(exc), raw) from exc


def _raise_for_status(resp: httpx.Response) -> None:
    if resp.status_code in TRANSIENT_STATUS:
        raise TransientLLMError(f"LLM HTTP {resp.status_code}")
    if resp.status_code >= 400:
        raise PermanentLLMError(f"LLM HTTP {resp.status_code}: {resp.text[:300]}")


async def _call_mock(client: httpx.AsyncClient, lead: dict[str, Any]) -> str:
    fields = ("lead_id", "name", "company", "email", "message")
    resp = await client.post(settings.MOCK_LLM_URL, json={k: lead[k] for k in fields})
    _raise_for_status(resp)
    return resp.text


async def _call_openai(
    client: httpx.AsyncClient, lead: dict[str, Any], correction: str | None
) -> str:
    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": json.dumps(lead)},
    ]
    if correction:
        messages.append({
            "role": "user",
            "content": f"Your previous reply was invalid: {correction}. "
                       "Reply again with only the corrected JSON object.",
        })
    resp = await client.post(
        f"{settings.OPENAI_BASE_URL}/chat/completions",
        headers={"Authorization": f"Bearer {settings.OPENAI_API_KEY}"},
        json={
            "model": settings.LLM_MODEL,
            "messages": messages,
            "temperature": 0,
            "response_format": {"type": "json_object"},
        },
    )
    _raise_for_status(resp)
    try:
        return resp.json()["choices"][0]["message"]["content"] or ""
    except (ValueError, KeyError, IndexError, TypeError) as exc:
        raise MalformedLLMOutput(f"unexpected API response: {exc}", resp.text) from exc


async def qualify(
    lead: dict[str, Any], correction: str | None = None
) -> QualificationOutput:
    """One LLM attempt. `correction` is the previous attempt's validation
    error, sent back so the model can fix its output."""
    try:
        async with httpx.AsyncClient(timeout=settings.LLM_TIMEOUT_SECONDS) as client:
            if settings.OPENAI_API_KEY:
                raw = await _call_openai(client, lead, correction)
            else:
                raw = await _call_mock(client, lead)
    except httpx.TransportError as exc:  # includes timeouts and connection errors
        raise TransientLLMError(f"{type(exc).__name__}: {exc}") from exc
    return parse_output(raw)