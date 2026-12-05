"""Tests for exponential backoff retries, Dead-Letter Queue capture, and safe DLQ replay."""

from __future__ import annotations

import pytest

from tests.conftest import build_signed_stripe_request


@pytest.mark.asyncio
async def test_transient_failure_recovers_within_retry_budget(app_and_client) -> None:
    _, client = app_and_client
    payload = {
        "id": "evt_retry_recover_1",
        "type": "invoice.paid",
        "created": 1733400000,
        "_simulate_transient_failures": 2,  # RETRY_MAX_ATTEMPTS=3 -> succeeds on 3rd attempt
        "data": {
            "object": {
                "id": "in_retry_ok_1",
                "customer": "cus_retry_1",
                "amount_due": 15000,
                "amount_paid": 15000,
            }
        },
    }
    raw, headers = build_signed_stripe_request(payload)
    resp = await client.post("/webhooks/stripe", content=raw, headers=headers)

    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "processed"
    assert body["retry_count"] == 2

    summary = (await client.get("/analytics/summary")).json()
    assert summary["dlq_pending_count"] == 0
    assert summary["net_revenue_usd"] == 150.0


@pytest.mark.asyncio
async def test_exhausted_retries_captured_in_dlq_and_safely_replayed(app_and_client) -> None:
    _, client = app_and_client
    payload = {
        "id": "evt_dlq_exhausted_1",
        "type": "invoice.paid",
        "created": 1733400500,
        "_simulate_transient_failures": 5,  # Exceeds max attempts -> DLQ
        "data": {
            "object": {
                "id": "in_dlq_1",
                "customer": "cus_dlq_1",
                "amount_due": 32000,
                "amount_paid": 32000,
            }
        },
    }
    raw, headers = build_signed_stripe_request(payload)
    resp = await client.post("/webhooks/stripe", content=raw, headers=headers)

    assert resp.status_code == 202
    assert resp.json()["status"] == "dead_lettered"
    assert resp.json()["retry_count"] == 3

    # Verify DLQ listing
    dlq_items = (await client.get("/webhooks/dlq")).json()
    assert len(dlq_items) == 1
    assert dlq_items[0]["event_id"] == "evt_dlq_exhausted_1"
    assert dlq_items[0]["failure_category"] == "transient_exhausted"
    assert dlq_items[0]["status"] == "pending"

    # Revenue not yet applied
    before = (await client.get("/analytics/summary")).json()
    assert before["net_revenue_usd"] == 0.0
    assert before["dlq_pending_count"] == 1

    # Replay DLQ
    replay = await client.post("/webhooks/dlq/replay", json={"event_ids": ["evt_dlq_exhausted_1"]})
    assert replay.status_code == 200
    replay_body = replay.json()
    assert replay_body["attempted"] == 1
    assert replay_body["replayed"] == 1
    assert replay_body["failed"] == 0

    # Metrics updated and DLQ cleared
    after = (await client.get("/analytics/summary")).json()
    assert after["net_revenue_usd"] == 320.0
    assert after["dlq_pending_count"] == 0
    assert after["dlq_replayed_count"] == 1
    assert after["replayed_events"] == 1

    # Replaying again is a safe no-op
    replay_again = await client.post("/webhooks/dlq/replay", json={})
    assert replay_again.status_code == 200
    assert replay_again.json()["attempted"] == 0
    assert (await client.get("/analytics/summary")).json()["net_revenue_usd"] == 320.0


@pytest.mark.asyncio
async def test_validation_error_dlq_and_replay_with_payload_override(app_and_client) -> None:
    _, client = app_and_client
    bad_payload = {
        "id": "evt_bad_schema_1",
        "type": "invoice.paid",
        "created": 1733400600,
        "data": {
            "object": {
                "id": "in_bad_1",
                # Missing required 'customer'
                "amount_due": 19900,
                "amount_paid": 19900,
            }
        },
    }
    raw, headers = build_signed_stripe_request(bad_payload)
    resp = await client.post("/webhooks/stripe", content=raw, headers=headers)
    assert resp.status_code == 202
    assert resp.json()["status"] == "dead_lettered"

    # Replay with corrected payload override
    fixed_payload = {
        "id": "evt_bad_schema_1",
        "type": "invoice.paid",
        "created": 1733400600,
        "data": {
            "object": {
                "id": "in_bad_1",
                "customer": "cus_fixed_1",
                "amount_due": 19900,
                "amount_paid": 19900,
            }
        },
    }
    replay = await client.post(
        "/webhooks/dlq/replay",
        json={
            "event_ids": ["evt_bad_schema_1"],
            "payload_overrides": {"evt_bad_schema_1": fixed_payload},
        },
    )
    assert replay.status_code == 200
    assert replay.json()["replayed"] == 1
    assert (await client.get("/analytics/summary")).json()["net_revenue_usd"] == 199.0
