"""HMAC-SHA256 webhook signature verification utilities."""

from __future__ import annotations

import hashlib
import hmac
import time


class SignatureVerificationError(Exception):
    """Raised when a webhook signature is missing, malformed, expired, or invalid."""


def compute_stripe_signature(payload: bytes, secret: str, timestamp: int | None = None) -> str:
    """Generate a Stripe-compatible signature header value: ``t=<ts>,v1=<hex>``."""
    ts = int(time.time()) if timestamp is None else timestamp
    signed_payload = f"{ts}.".encode() + payload
    digest = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def verify_stripe_signature(
    payload: bytes,
    signature_header: str | None,
    secret: str,
    tolerance_seconds: int = 300,
    now: int | None = None,
) -> None:
    """Verify a Stripe HMAC-SHA256 webhook signature header.

    Expects ``t=<unix_timestamp>,v1=<hex_digest>``. Uses constant-time digest
    comparison to prevent timing side-channel attacks.
    """
    if not signature_header:
        raise SignatureVerificationError("Missing Stripe signature header")

    parts: dict[str, list[str]] = {}
    for segment in signature_header.split(","):
        if "=" not in segment:
            continue
        key, value = segment.strip().split("=", 1)
        parts.setdefault(key, []).append(value)

    timestamps = parts.get("t")
    signatures = parts.get("v1")
    if not timestamps or not signatures:
        raise SignatureVerificationError("Malformed Stripe signature header")

    try:
        ts = int(timestamps[0])
    except ValueError as exc:
        raise SignatureVerificationError("Invalid timestamp in Stripe signature header") from exc

    current_time = int(time.time()) if now is None else now
    if tolerance_seconds > 0 and abs(current_time - ts) > tolerance_seconds:
        raise SignatureVerificationError("Stripe signature timestamp outside tolerance window")

    signed_payload = f"{ts}.".encode() + payload
    expected = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()

    if not any(hmac.compare_digest(expected, candidate) for candidate in signatures):
        raise SignatureVerificationError("Invalid Stripe HMAC-SHA256 signature")


def compute_crm_signature(payload: bytes, secret: str) -> str:
    """Generate a CRM webhook signature header value: ``sha256=<hex>``."""
    digest = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_crm_signature(payload: bytes, signature_header: str | None, secret: str) -> None:
    """Verify a CRM HMAC-SHA256 webhook signature header (``sha256=<hex>``)."""
    if not signature_header:
        raise SignatureVerificationError("Missing CRM signature header")

    if not signature_header.startswith("sha256="):
        raise SignatureVerificationError("Malformed CRM signature header; expected 'sha256=<hex>'")

    provided = signature_header.removeprefix("sha256=").strip()
    if not provided:
        raise SignatureVerificationError("Empty CRM signature digest")

    expected = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, provided):
        raise SignatureVerificationError("Invalid CRM HMAC-SHA256 signature")
