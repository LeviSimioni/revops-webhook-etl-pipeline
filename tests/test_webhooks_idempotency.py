"""Tests for database-enforced idempotency and out-of-order event reconciliation."""

from __future__ import annotations

import asyncio

import pytest

from tests.conftest import build_signed_crm_request, build_signed_stripe_request


@pytest.mark.asyncio
async def test_duplicate_stripe_event_blocked_and_never_double_counted(app_and_client) -> None:
    _, client = app_and_client
    payload = {
        "id": "evt_dup_invoice_1",
        "type": "invoice.paid",
        "created": 1733400000,
        "data": {
            "object": {
                "id": "in_dup_1",
                "customer": "cus_dup_1",
                "amount_due": 25000,
                "amount_paid": 25000,
            }
        },
    }
    raw, headers = build_signed_stripe_request(payload)

    first = await client.post("/webhooks/stripe", content=raw, headers=headers)
    second = await client.post("/webhooks/stripe", content=raw, headers=headers)

    assert first.status_code == 200
    assert first.json()["status"] == "processed"
    assert first.json()["idempotent"] is False

    assert second.status_code == 200
    assert second.json()["status"] == "duplicate"
    assert second.json()["idempotent"] is True

    summary = (await client.get("/analytics/summary")).json()
    assert summary["total_raw_events"] == 1
    assert summary["paid_invoices"] == 1
    assert summary["net_revenue_usd"] == 250.0


@pytest.mark.asyncio
async def test_concurrent_duplicate_burst_is_atomic(app_and_client) -> None:
    _, client = app_and_client
    payload = {
        "id": "evt_race_burst_1",
        "type": "invoice.paid",
        "created": 1733400100,
        "data": {
            "object": {
                "id": "in_race_1",
                "customer": "cus_race_1",
                "amount_due": 49900,
                "amount_paid": 49900,
            }
        },
    }
    raw, headers = build_signed_stripe_request(payload)

    responses = await asyncio.gather(
        *(client.post("/webhooks/stripe", content=raw, headers=headers) for _ in range(10))
    )
    assert all(r.status_code == 200 for r in responses)
    statuses = [r.json()["status"] for r in responses]
    assert statuses.count("processed") == 1
    assert statuses.count("duplicate") == 9

    summary = (await client.get("/analytics/summary")).json()
    assert summary["total_raw_events"] == 1
    assert summary["net_revenue_usd"] == 499.0


@pytest.mark.asyncio
async def test_out_of_order_subscription_does_not_resurrect_canceled_sub(app_and_client) -> None:
    _, client = app_and_client

    # Newer cancellation arrives first (t = 2000)
    cancel_payload = {
        "id": "evt_sub_cancel_ooo",
        "type": "customer.subscription.deleted",
        "created": 1733402000,
        "data": {
            "object": {
                "id": "sub_ooo_1",
                "customer": "cus_ooo_1",
                "plan_id": "plan_scale_mo",
                "plan_interval": "month",
                "amount_cents": 59900,
                "status": "canceled",
            }
        },
    }
    raw_cancel, headers_cancel = build_signed_stripe_request(cancel_payload)
    r1 = await client.post("/webhooks/stripe", content=raw_cancel, headers=headers_cancel)
    assert r1.status_code == 200

    # Stale older active event arrives late (t = 1000)
    stale_payload = {
        "id": "evt_sub_stale_ooo",
        "type": "customer.subscription.updated",
        "created": 1733401000,
        "data": {
            "object": {
                "id": "sub_ooo_1",
                "customer": "cus_ooo_1",
                "plan_id": "plan_scale_mo",
                "plan_interval": "month",
                "amount_cents": 59900,
                "status": "active",
            }
        },
    }
    raw_stale, headers_stale = build_signed_stripe_request(stale_payload)
    r2 = await client.post("/webhooks/stripe", content=raw_stale, headers=headers_stale)
    assert r2.status_code == 200

    summary = (await client.get("/analytics/summary")).json()
    assert summary["active_subscriptions"] == 0
    assert summary["canceled_subscriptions"] == 1
    assert summary["mrr_usd"] == 0.0
    assert summary["churn_rate_pct"] == 100.0


@pytest.mark.asyncio
async def test_crm_idempotency_and_out_of_order_guard(app_and_client) -> None:
    _, client = app_and_client

    won_payload = {
        "event_id": "crm_won_1",
        "event_type": "deal.closed_won",
        "occurred_at": "2026-12-05T15:00:00Z",
        "data": {
            "deal_id": "deal_ooo_1",
            "account_id": "acct_1",
            "deal_name": "Acme Annual",
            "amount_usd": 24000.00,
            "stage": "closed_won",
        },
    }
    raw_won, headers_won = build_signed_crm_request(won_payload)
    assert (
        await client.post("/webhooks/crm", content=raw_won, headers=headers_won)
    ).status_code == 200

    # Duplicate replay
    dup = await client.post("/webhooks/crm", content=raw_won, headers=headers_won)
    assert dup.json()["status"] == "duplicate"

    # Older proposal update arriving late should NOT revert closed_won
    stale_proposal = {
        "event_id": "crm_proposal_stale_1",
        "event_type": "deal.updated",
        "occurred_at": "2026-12-05T10:00:00Z",
        "data": {
            "deal_id": "deal_ooo_1",
            "account_id": "acct_1",
            "deal_name": "Acme Annual",
            "amount_usd": 18000.00,
            "stage": "proposal",
        },
    }
    raw_stale, headers_stale = build_signed_crm_request(stale_proposal)
    assert (
        await client.post("/webhooks/crm", content=raw_stale, headers=headers_stale)
    ).status_code == 200

    summary = (await client.get("/analytics/summary")).json()
    assert summary["closed_won_deals"] == 1
    assert summary["closed_won_usd"] == 24000.0
    assert summary["open_pipeline_usd"] == 0.0
