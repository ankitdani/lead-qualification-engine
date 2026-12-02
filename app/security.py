"""HMAC-SHA256 webhook signature verification."""
"""Recomputes the HMAC of the raw body with the webhook secret and compares it
to the signature sent in the request header."""

import hashlib
import hmac

SIGNATURE_PREFIX = "sha256="

def compute_signature(secret: str, raw_body: bytes):
    return hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()

def verify_signature(secret: str, raw_body: bytes, header_value: str | None):
    if not header_value:
        return False
    received = header_value.strip().lower()
    if received.startswith(SIGNATURE_PREFIX):
        received = received[len(SIGNATURE_PREFIX):]
    expected = compute_signature(secret, raw_body)
    return hmac.compare_digest(expected.encode(), received.encode())
