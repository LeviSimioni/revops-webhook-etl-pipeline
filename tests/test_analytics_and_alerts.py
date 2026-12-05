"""Tests for 3-layer ETL analytics marts and Slack/Discord alert dispatching."""

from __future__ import annotations

import pytest

from app.alerts import AlertDispatcher
from app.config import Settings
from tests.conftest import build_signed_crm_request, build_signed_stripe_request


@pytest.mark.asyncio
async def test_analytics_marts_mrr_net_revenue_churn_and_crm_pipeline(app_and_client) -> None:
    app, client = app_and_client

    stripe_events = [
        # Active monthly subscription: $200/mo
        {
            "id": "evt_mrr_1",
            "type": "customer.subscription.created",
            "created": 1733400000,
            "data": {
                "object": {
                    "id": "sub_1",
                    "customer": "cus_1",
                    "plan_id": "plan_growth",
                    "plan_interval": "month",
                    "amount_cents": 20000,
                    "status": "active",
                }
            },
        },
        # Active annual subscription: $12,000/yr -> $1,000/mo MRR
        {
            "id": "evt_mrr_2",
            "type": "customer.subscription.created",
            "created": 1733400010,
            "data": {
                "object": {
                    "id": "sub_2",
                    "customer": "cus_2",
                    "plan_id": "plan_enterprise",
                    "plan_interval": "year",
                    "amount_cents": 1200000,
                    "status": "active",
                }
            },
        },
        # Canceled monthly subscription: $100/mo (counts toward churn rate, excluded from MRR)
        {
            "id": "evt_mrr_3",
            "type": "customer.subscription.deleted",
            "created": 1733400020,
            "data": {
                "object": {
                    "id": "sub_3",
                    "customer": "cus_3",
                    "plan_id": "plan_starter",
                    "plan_interval": "month",
                    "amount_cents": 10000,
                    "status": "canceled",
                }
            },
        },
        # Paid invoice $1,200
        {
            "id": "evt_rev_1",
            "type": "invoice.paid",
            "created": 1733400030,
            "data": {
                "object": {
                    "id": "in_1",
                    "subscription": "sub_2",
                    "customer": "cus_2",
                    "amount_due": 120000,
                    "amount_paid": 120000,
                }
            },
        },
        # Paid invoice $200, then refunded $200
        {
            "id": "evt_rev_2",
            "type": "invoice.paid",
            "created": 1733400040,
            "data": {
                "object": {
                    "id": "in_2",
                    "subscription": "sub_1",
                    "customer": "cus_1",
                    "amount_due": 20000,
                    "amount_paid": 20000,
                }
            },
        },
        {
            "id": "evt_rev_3",
            "type": "charge.refunded",
            "created": 1733400050,
            "data": {
                "object": {
                    "invoice": "in_2",
                    "customer": "cus_1",
                    "amount": 20000,
                    "amount_refunded": 20000,
                }
            },
        },
        # High-value failed invoice $650 (must trigger Slack dry-run alert!)
        {
            "id": "evt_rev_fail_hi",
            "type": "invoice.payment_failed",
            "created": 1733400060,
            "data": {
                "object": {
                    "id": "in_fail_hi",
                    "subscription": "sub_2",
                    "customer": "cus_2",
                    "amount_due": 65000,
                    "failure_code": "insufficient_funds",
                }
            },
        },
        # Low-value failed invoice $49 (below $500 threshold -> must NOT trigger high-value alert)
        {
            "id": "evt_rev_fail_lo",
            "type": "invoice.payment_failed",
            "created": 1733400070,
            "data": {
                "object": {
                    "id": "in_fail_lo",
                    "subscription": "sub_1",
                    "customer": "cus_1",
                    "amount_due": 4900,
                    "failure_code": "card_declined",
                }
            },
        },
    ]

    for ev in stripe_events:
        raw, headers = build_signed_stripe_request(ev)
        r = await client.post("/webhooks/stripe", content=raw, headers=headers)
        assert r.status_code == 200

    crm_events = [
        {
            "event_id": "crm_1",
            "event_type": "deal.closed_won",
            "occurred_at": "2026-12-05T10:00:00Z",
            "data": {
                "deal_id": "d_1",
                "account_id": "a_1",
                "deal_name": "Enterprise A",
                "amount_usd": 15000.0,
            },
        },
        {
            "event_id": "crm_2",
            "event_type": "deal.closed_lost",
            "occurred_at": "2026-12-05T10:05:00Z",
            "data": {
                "deal_id": "d_2",
                "account_id": "a_2",
                "deal_name": "Enterprise B",
                "amount_usd": 5000.0,
            },
        },
        {
            "event_id": "crm_3",
            "event_type": "deal.updated",
            "occurred_at": "2026-12-05T10:10:00Z",
            "data": {
                "deal_id": "d_3",
                "account_id": "a_3",
                "deal_name": "Enterprise C",
                "stage": "negotiation",
                "amount_usd": 10000.0,
            },
        },
    ]

    for ev in crm_events:
        raw, headers = build_signed_crm_request(ev)
        r = await client.post("/webhooks/crm", content=raw, headers=headers)
        assert r.status_code == 200

    summary = (await client.get("/analytics/summary")).json()

    # MRR / ARR / Churn
    assert summary["active_subscriptions"] == 2
    assert summary["canceled_subscriptions"] == 1
    assert summary["mrr_usd"] == 1200.0
    assert summary["arr_usd"] == 14400.0
    assert summary["churn_rate_pct"] == 33.33

    # Revenue & Failed Payment Rate (2 paid/refunded + 2 failed = 4 -> 50.0% failed)
    assert summary["gross_revenue_usd"] == 1400.0
    assert summary["total_refunds_usd"] == 200.0
    assert summary["net_revenue_usd"] == 1200.0
    assert summary["failed_invoices"] == 2
    assert summary["failed_payment_amount_usd"] == 699.0
    assert summary["failed_payment_rate_pct"] == 50.0

    # CRM Pipeline
    assert summary["closed_won_deals"] == 1
    assert summary["closed_lost_deals"] == 1
    assert summary["closed_won_usd"] == 15000.0
    assert summary["open_pipeline_usd"] == 10000.0
    assert summary["win_rate_pct"] == 50.0

    # Alerts: only the $650 failure should have fired (threshold = $500)
    assert app.state.alerts.sent_count == 1
    alert = app.state.alerts.recent_alerts[0]
    assert alert["alert_type"] == "high_value_payment_failure"
    assert alert["dry_run"] is True
    assert "in_fail_hi" in alert["payload"]["text"]


@pytest.mark.asyncio
async def test_discord_alert_payload_formatting() -> None:
    cfg = Settings(
        alert_provider="discord",
        alert_dry_run=True,
        high_value_failure_threshold_usd=500.0,
    )
    dispatcher = AlertDispatcher(cfg)
    try:
        record = await dispatcher.notify_dlq_event(
            event_id="evt_disc_1",
            source="stripe",
            event_type="invoice.paid",
            failure_category="validation_error",
            failure_reason="Missing customer field",
            retry_count=0,
        )
        assert record["provider"] == "discord"
        assert "embeds" in record["payload"]
        assert record["payload"]["embeds"][0]["title"].startswith("Webhook Event Routed to DLQ")
    finally:
        await dispatcher.close()
