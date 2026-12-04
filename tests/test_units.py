"""Fast unit checks for the pure building blocks."""

import json
import logging
import uuid

import httpx
import pytest

from app.llm import MalformedLLMOutput, PermanentLLMError, TransientLLMError, _raise_for_status, parse_output
from app.logging_config import JsonFormatter, bind_log_context, clear_log_context
from app.security import compute_signature, verify_signature
from app.tasks import backoff_with_jitter, delivery_id_for


def test_signature_accepts_prefixed_and_bare_hex_and_rejects_tampering():
    body = b'{"a": 1}'
    sig = compute_signature("secret-a", body)
    assert verify_signature("secret-a", body, sig)
    assert verify_signature("secret-a", body, "sha256=" + sig)
    assert not verify_signature("secret-a", body + b" ", sig)
    assert not verify_signature("secret-b", body, sig)
    assert not verify_signature("secret-a", body, None)


@pytest.mark.parametrize("retries", range(10))
def test_backoff_is_exponential_jittered_and_capped(retries):
    ceiling = min(60, 2 * 2**retries)
    for _ in range(50):
        delay = backoff_with_jitter(retries)
        assert ceiling / 2 <= delay <= ceiling


def test_delivery_id_is_deterministic_per_lead():
    lead = uuid.uuid4()
    assert delivery_id_for(lead) == delivery_id_for(lead)
    assert delivery_id_for(lead) != delivery_id_for(uuid.uuid4())


@pytest.mark.parametrize("status", [429, 502, 503, 504])
def test_llm_transient_statuses(status):
    with pytest.raises(TransientLLMError):
        _raise_for_status(httpx.Response(status))


@pytest.mark.parametrize("status", [400, 401, 404, 422])
def test_llm_permanent_statuses(status):
    with pytest.raises(PermanentLLMError):
        _raise_for_status(httpx.Response(status))


@pytest.mark.parametrize(
    "raw",
    [
        '{"score": 82, "tier": "HOT", "intent_category": "enterprise',  # truncated
        '{"score": 101, "tier": "HOT", "intent_category": "x", "reasoning": "y"}',
        '{"score": 50, "tier": "LUKEWARM", "intent_category": "x", "reasoning": "y"}',
        '{"score": 50, "tier": "WARM", "intent_category": "x", "reasoning": "' + "z" * 251 + '"}',
    ],
)
def test_malformed_llm_output_is_rejected(raw):
    with pytest.raises(MalformedLLMOutput):
        parse_output(raw)


def test_json_log_line_carries_context_ids():
    bind_log_context(correlation_id="c-1", tenant_id="t-1", lead_id="l-1")
    try:
        record = logging.makeLogRecord(
            {"msg": "lead scored", "levelname": "INFO", "event": "lead.scored"}
        )
        line = json.loads(JsonFormatter().format(record))
    finally:
        clear_log_context()
    assert line["event"] == "lead.scored"
    assert (line["correlation_id"], line["tenant_id"], line["lead_id"]) == ("c-1", "t-1", "l-1")
    assert {"timestamp", "level"} <= line.keys()
