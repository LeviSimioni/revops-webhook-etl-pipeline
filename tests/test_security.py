"""Tests for HMAC-SHA256 webhook signature verification."""

from __future__ import annotations

import time

import pytest

from tests.conftest import (
    TEST_CRM_SECRET,
    TEST_STRIPE_SECRET,
    build_signed_crm_request,
    build_signed_stripe_request,
)


@pytest.mark.asyncio
async def test_stripe_valid_signature_accepted(app_and_client) -> None:
    _, client = app_and_client
    payload = {
        "id": "evt_sig_ok_1",
        "type": "invoice.paid",
        "created": int(time.time()),
        "data": {
            "object": {
                "id": "in_sig_1",
                "customer": "cus_sig_1",
                "amount_due": 9900,
                "amount_paid": 9900,
            }
        },
    }
    raw, headers = build_signed_stripe_request(payload)
    resp = await client.post("/webhooks/stripe", content=raw, headers=headers)
    assert resp.status_code == 200
    assert resp.json()["status"] == "processed"


@pytest.mark.asyncio
async def test_stripe_tampered_payload_rejected_with_401(app_and_client) -> None:
    app, client = app_and_client
    payload = {
        "id": "evt_tampered_1",
        "type": "invoice.paid",
        "created": int(time.time()),
        "data": {
            "object": {
                "id": "in_tampered_1",
                "customer": "cus_1",
                "amount_due": 9900,
                "amount_paid": 9900,
            }
        },
    }
    raw, headers = build_signed_stripe_request(payload)
    tampered_raw = raw.replace(b"9900", b"100")

    resp = await client.post("/webhooks/stripe", content=tampered_raw, headers=headers)
    assert resp.status_code == 401
    assert "Invalid webhook signature" in resp.json()["detail"]

    # Ensure tampered payload was never persisted in raw_events
    async with app.state.db.pool.connection() as conn, conn.cursor() as cur:
        await cur.execute("SELECT COUNT(*) AS cnt FROM raw_events")
        row = await cur.fetchone()
        assert row["cnt"] == 0


@pytest.mark.asyncio
async def test_stripe_missing_and_expired_signatures_rejected(app_and_client) -> None:
    _, client = app_and_client
    payload = {"id": "evt_missing_sig", "type": "invoice.paid", "data": {"object": {}}}

    # Missing header
    resp_missing = await client.post("/webhooks/stripe", json=payload)
    assert resp_missing.status_code == 401

    # Expired timestamp (> 300s tolerance)
    old_ts = int(time.time()) - 900
    raw, headers = build_signed_stripe_request(payload, secret=TEST_STRIPE_SECRET, timestamp=old_ts)
    resp_expired = await client.post("/webhooks/stripe", content=raw, headers=headers)
    assert resp_expired.status_code == 401


@pytest.mark.asyncio
async def test_crm_signature_validation(app_and_client) -> None:
    _, client = app_and_client
    payload = {
        "event_id": "crm_sig_1",
        "event_type": "deal.created",
        "occurred_at": "2026-12-05T10:00:00Z",
        "data": {
            "deal_id": "deal_1",
            "account_id": "acct_1",
            "deal_name": "Enterprise Expansion",
            "amount_usd": 12000.00,
            "stage": "proposal",
        },
    }

    # Wrong secret -> 401
    raw_bad, headers_bad = build_signed_crm_request(payload, secret="wrong_secret")
    resp_bad = await client.post("/webhooks/crm", content=raw_bad, headers=headers_bad)
    assert resp_bad.status_code == 401

    # Missing header -> 401
    resp_missing = await client.post("/webhooks/crm", json=payload)
    assert resp_missing.status_code == 401

    # Valid signature -> 200
    raw_ok, headers_ok = build_signed_crm_request(payload, secret=TEST_CRM_SECRET)
    resp_ok = await client.post("/webhooks/crm", content=raw_ok, headers=headers_ok)
    assert resp_ok.status_code == 200
    assert resp_ok.json()["status"] == "processed"
