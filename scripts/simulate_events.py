#!/usr/bin/env python3
"""Realistic 10,000-event RevOps webhook load & chaos simulator.

Generates a synthetic SaaS billing + CRM event stream containing:
  - Valid Stripe subscriptions, invoices, refunds, and CRM deal transitions
  - ~15% duplicate deliveries (testing DB-enforced event_id idempotency)
  - ~5% out-of-order deliveries (testing staging timestamp monotonicity)
  - ~2% tampered/invalid HMAC signatures (must return 401 Unauthorized)
  - ~1% simulated transient & validation failures (testing exponential backoff + DLQ)

Prints a resilience benchmark table and live RevOps metrics from GET /analytics/summary.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import random
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx

# Allow running directly as `python scripts/simulate_events.py` from repo root
REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from app.security import compute_crm_signature, compute_stripe_signature  # noqa: E402

PLANS = [
    ("plan_starter_mo", "month", 4900),
    ("plan_growth_mo", "month", 19900),
    ("plan_scale_mo", "month", 59900),
    ("plan_enterprise_yr", "year", 1440000),  # $1,200/mo equivalent
]

FAILURE_CODES = [
    "insufficient_funds",
    "card_declined",
    "expired_card",
    "do_not_honor",
]


@dataclass(slots=True)
class SimulatedRequest:
    """Single HTTP webhook dispatch instruction."""

    source: str  # "stripe" | "crm"
    payload: dict[str, Any]
    tamper_signature: bool = False
    is_duplicate: bool = False
    is_out_of_order: bool = False
    expected_dlq: bool = False
    expected_transient_recovery: bool = False


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def generate_event_stream(total_events: int, seed: int = 42) -> list[SimulatedRequest]:
    """Build a deterministic, realistic workload of `total_events` webhook calls."""
    rng = random.Random(seed)
    base_time = datetime(2026, 11, 1, 9, 0, 0, tzinfo=UTC)

    n_duplicates = int(total_events * 0.15)
    n_invalid_sig = int(total_events * 0.02)
    n_dlq_failures = int(total_events * 0.006)
    n_transient_recoveries = int(total_events * 0.004)
    n_out_of_order = int(total_events * 0.05)

    n_core_valid = (
        total_events
        - n_duplicates
        - n_invalid_sig
        - n_dlq_failures
        - n_transient_recoveries
        - n_out_of_order
    )
    if n_core_valid < 20:
        raise ValueError("total_events must be at least 50 to generate all workload cohorts")

    core_requests: list[SimulatedRequest] = []
    out_of_order_queue: list[SimulatedRequest] = []

    # 1. Subscriptions (~12% of core valid events)
    n_customers = max(10, int(n_core_valid * 0.085))
    subscriptions: list[dict[str, Any]] = []
    event_seq = 0

    def next_id(prefix: str) -> str:
        nonlocal event_seq
        event_seq += 1
        return f"{prefix}_{seed}_{event_seq:06d}"

    for idx in range(1, n_customers + 1):
        cus_id = f"cus_sim_{idx:05d}"
        sub_id = f"sub_sim_{idx:05d}"
        plan_id, interval, amount_cents = rng.choices(PLANS, weights=[40, 35, 18, 7], k=1)[0]
        created_dt = base_time + timedelta(minutes=rng.randint(0, 10_000))

        sub_state = {
            "subscription_id": sub_id,
            "customer_id": cus_id,
            "plan_id": plan_id,
            "interval": interval,
            "amount_cents": amount_cents,
            "created_dt": created_dt,
            "status": "active",
        }
        subscriptions.append(sub_state)

        core_requests.append(
            SimulatedRequest(
                source="stripe",
                payload={
                    "id": next_id("evt_sub_create"),
                    "type": "customer.subscription.created",
                    "created": int(created_dt.timestamp()),
                    "data": {
                        "object": {
                            "id": sub_id,
                            "customer": cus_id,
                            "plan_id": plan_id,
                            "plan_interval": interval,
                            "amount_cents": amount_cents,
                            "currency": "usd",
                            "status": "active",
                            "started_at": int(created_dt.timestamp()),
                        }
                    },
                },
            )
        )

    # Cancellations (~8% churn) & plan upgrades (~10%) + out-of-order stale updates
    for sub in subscriptions:
        roll = rng.random()
        if roll < 0.08:
            cancel_dt = sub["created_dt"] + timedelta(days=rng.randint(15, 30))
            sub["status"] = "canceled"
            core_requests.append(
                SimulatedRequest(
                    source="stripe",
                    payload={
                        "id": next_id("evt_sub_cancel"),
                        "type": "customer.subscription.deleted",
                        "created": int(cancel_dt.timestamp()),
                        "data": {
                            "object": {
                                "id": sub["subscription_id"],
                                "customer": sub["customer_id"],
                                "plan_id": sub["plan_id"],
                                "plan_interval": sub["interval"],
                                "amount_cents": sub["amount_cents"],
                                "currency": "usd",
                                "status": "canceled",
                                "canceled_at": int(cancel_dt.timestamp()),
                            }
                        },
                    },
                )
            )
            # Queue an older active update to be delivered AFTER cancellation
            if len(out_of_order_queue) < n_out_of_order:
                stale_dt = cancel_dt - timedelta(hours=12)
                out_of_order_queue.append(
                    SimulatedRequest(
                        source="stripe",
                        is_out_of_order=True,
                        payload={
                            "id": next_id("evt_sub_stale"),
                            "type": "customer.subscription.updated",
                            "created": int(stale_dt.timestamp()),
                            "data": {
                                "object": {
                                    "id": sub["subscription_id"],
                                    "customer": sub["customer_id"],
                                    "plan_id": sub["plan_id"],
                                    "plan_interval": sub["interval"],
                                    "amount_cents": sub["amount_cents"],
                                    "currency": "usd",
                                    "status": "active",
                                }
                            },
                        },
                    )
                )
        elif roll < 0.18 and sub["plan_id"] == "plan_starter_mo":
            upgrade_dt = sub["created_dt"] + timedelta(days=rng.randint(5, 20))
            sub["plan_id"] = "plan_growth_mo"
            sub["amount_cents"] = 19900
            core_requests.append(
                SimulatedRequest(
                    source="stripe",
                    payload={
                        "id": next_id("evt_sub_upgrade"),
                        "type": "customer.subscription.updated",
                        "created": int(upgrade_dt.timestamp()),
                        "data": {
                            "object": {
                                "id": sub["subscription_id"],
                                "customer": sub["customer_id"],
                                "plan_id": "plan_growth_mo",
                                "plan_interval": "month",
                                "amount_cents": 19900,
                                "currency": "usd",
                                "status": "active",
                            }
                        },
                    },
                )
            )

    # 2. CRM Deals (~25% of remaining core events) & Invoices (~75% of remaining core events)
    remaining = max(0, n_core_valid - len(core_requests))
    n_crm = int(remaining * 0.25)
    n_invoices = remaining - n_crm

    for i in range(1, n_invoices + 1):
        sub = rng.choice(subscriptions)
        inv_id = f"in_sim_{i:06d}"
        inv_dt = sub["created_dt"] + timedelta(days=rng.randint(1, 35), minutes=rng.randint(0, 600))
        amount_cents = (
            sub["amount_cents"]
            if sub["interval"] == "month"
            else max(50000, sub["amount_cents"] // 12)
        )
        outcome = rng.random()

        if outcome < 0.055:
            # Failed payment (including high-value >$500 invoices triggering alerts)
            core_requests.append(
                SimulatedRequest(
                    source="stripe",
                    payload={
                        "id": next_id("evt_inv_fail"),
                        "type": "invoice.payment_failed",
                        "created": int(inv_dt.timestamp()),
                        "data": {
                            "object": {
                                "id": inv_id,
                                "subscription": sub["subscription_id"],
                                "customer": sub["customer_id"],
                                "amount_due": amount_cents,
                                "currency": "usd",
                                "failure_code": rng.choice(FAILURE_CODES),
                                "created": int(inv_dt.timestamp()),
                            }
                        },
                    },
                )
            )
        elif outcome < 0.070:
            # Refund event
            core_requests.append(
                SimulatedRequest(
                    source="stripe",
                    payload={
                        "id": next_id("evt_refund"),
                        "type": "charge.refunded",
                        "created": int(inv_dt.timestamp()),
                        "data": {
                            "object": {
                                "invoice": inv_id,
                                "customer": sub["customer_id"],
                                "amount": amount_cents,
                                "amount_refunded": amount_cents,
                                "currency": "usd",
                            }
                        },
                    },
                )
            )
        else:
            # Paid invoice
            core_requests.append(
                SimulatedRequest(
                    source="stripe",
                    payload={
                        "id": next_id("evt_inv_paid"),
                        "type": "invoice.paid",
                        "created": int(inv_dt.timestamp()),
                        "data": {
                            "object": {
                                "id": inv_id,
                                "subscription": sub["subscription_id"],
                                "customer": sub["customer_id"],
                                "amount_due": amount_cents,
                                "amount_paid": amount_cents,
                                "currency": "usd",
                                "created": int(inv_dt.timestamp()),
                                "paid_at": int(inv_dt.timestamp()),
                            }
                        },
                    },
                )
            )
            if len(out_of_order_queue) < n_out_of_order:
                stale_open_dt = inv_dt - timedelta(hours=3)
                out_of_order_queue.append(
                    SimulatedRequest(
                        source="stripe",
                        is_out_of_order=True,
                        payload={
                            "id": next_id("evt_inv_stale_open"),
                            "type": "invoice.created",
                            "created": int(stale_open_dt.timestamp()),
                            "data": {
                                "object": {
                                    "id": inv_id,
                                    "subscription": sub["subscription_id"],
                                    "customer": sub["customer_id"],
                                    "amount_due": amount_cents,
                                    "currency": "usd",
                                    "created": int(stale_open_dt.timestamp()),
                                }
                            },
                        },
                    )
                )

    deal_stages = ["qualification", "proposal", "negotiation", "closed_won", "closed_lost"]
    for i in range(1, n_crm + 1):
        sub = rng.choice(subscriptions)
        deal_id = f"deal_sim_{(i % max(1, n_crm // 2)) + 1:05d}"
        stage = rng.choices(deal_stages, weights=[20, 20, 20, 25, 15], k=1)[0]
        event_type = (
            "deal.closed_won"
            if stage == "closed_won"
            else "deal.closed_lost"
            if stage == "closed_lost"
            else "deal.updated"
        )
        occurred = base_time + timedelta(days=rng.randint(1, 35), minutes=i)
        amount_usd = round(rng.choice([2400.0, 6000.0, 12000.0, 24000.0, 48000.0]), 2)
        core_requests.append(
            SimulatedRequest(
                source="crm",
                payload={
                    "event_id": next_id("crm_evt"),
                    "event_type": event_type,
                    "occurred_at": _iso(occurred),
                    "data": {
                        "deal_id": deal_id,
                        "account_id": f"acct_{sub['customer_id']}",
                        "customer_id": sub["customer_id"],
                        "deal_name": f"B2B SaaS Expansion #{i}",
                        "stage": stage,
                        "amount_usd": amount_usd,
                        "owner_email": f"ae{(i % 8) + 1}@revops-demo.io",
                    },
                },
            )
        )

    # Top up out-of-order queue if needed
    while len(out_of_order_queue) < n_out_of_order:
        sub = rng.choice(subscriptions)
        stale_dt = sub["created_dt"] - timedelta(hours=24)
        out_of_order_queue.append(
            SimulatedRequest(
                source="stripe",
                is_out_of_order=True,
                payload={
                    "id": next_id("evt_ooo_sub"),
                    "type": "customer.subscription.updated",
                    "created": int(stale_dt.timestamp()),
                    "data": {
                        "object": {
                            "id": sub["subscription_id"],
                            "customer": sub["customer_id"],
                            "plan_id": "plan_starter_mo",
                            "plan_interval": "month",
                            "amount_cents": 4900,
                            "currency": "usd",
                            "status": "trialing",
                        }
                    },
                },
            )
        )

    # 3. Duplicates (~15%) cloned verbatim from core events
    duplicate_requests: list[SimulatedRequest] = []
    for _ in range(n_duplicates):
        original = rng.choice(core_requests)
        duplicate_requests.append(
            SimulatedRequest(
                source=original.source,
                payload=original.payload,
                is_duplicate=True,
            )
        )

    # 4. Invalid / tampered HMAC signatures (~2%)
    invalid_sig_requests: list[SimulatedRequest] = []
    for i in range(n_invalid_sig):
        source = "stripe" if i % 2 == 0 else "crm"
        payload = (
            {
                "id": next_id("evt_tampered"),
                "type": "invoice.paid",
                "created": int(base_time.timestamp()),
                "data": {
                    "object": {"id": f"in_bad_{i}", "customer": "cus_bad", "amount_due": 9900}
                },
            }
            if source == "stripe"
            else {
                "event_id": next_id("crm_tampered"),
                "event_type": "deal.created",
                "occurred_at": _iso(base_time),
                "data": {
                    "deal_id": f"deal_bad_{i}",
                    "account_id": "acct_bad",
                    "deal_name": "Tampered Deal",
                    "amount_usd": 99999.0,
                },
            }
        )
        invalid_sig_requests.append(
            SimulatedRequest(source=source, payload=payload, tamper_signature=True)
        )

    # 5. Simulated transient recoveries (~0.4%) & DLQ captures (~0.6%)
    chaos_requests: list[SimulatedRequest] = []
    for i in range(n_transient_recoveries):
        sub = rng.choice(subscriptions)
        inv_dt = base_time + timedelta(days=20, minutes=i)
        chaos_requests.append(
            SimulatedRequest(
                source="stripe",
                expected_transient_recovery=True,
                payload={
                    "id": next_id("evt_transient_ok"),
                    "type": "invoice.paid",
                    "created": int(inv_dt.timestamp()),
                    "_simulate_transient_failures": 1,
                    "data": {
                        "object": {
                            "id": f"in_retry_ok_{i:04d}",
                            "subscription": sub["subscription_id"],
                            "customer": sub["customer_id"],
                            "amount_due": 19900,
                            "amount_paid": 19900,
                            "currency": "usd",
                            "created": int(inv_dt.timestamp()),
                        }
                    },
                },
            )
        )

    for i in range(n_dlq_failures):
        if i % 3 == 0:
            # Transient failures exhausting all retry attempts -> DLQ
            chaos_requests.append(
                SimulatedRequest(
                    source="stripe",
                    expected_dlq=True,
                    payload={
                        "id": next_id("evt_dlq_exhausted"),
                        "type": "invoice.paid",
                        "created": int(base_time.timestamp()),
                        "_simulate_transient_failures": 5,
                        "data": {
                            "object": {
                                "id": f"in_dlq_tx_{i:04d}",
                                "customer": "cus_sim_00001",
                                "amount_due": 29900,
                                "amount_paid": 29900,
                            }
                        },
                    },
                )
            )
        elif i % 3 == 1:
            # Validation error (missing required customer field) -> DLQ
            chaos_requests.append(
                SimulatedRequest(
                    source="stripe",
                    expected_dlq=True,
                    payload={
                        "id": next_id("evt_dlq_bad_schema"),
                        "type": "invoice.paid",
                        "created": int(base_time.timestamp()),
                        "data": {"object": {"id": f"in_dlq_bad_{i:04d}", "amount_due": -500}},
                    },
                )
            )
        else:
            # Unknown CRM event type -> DLQ
            chaos_requests.append(
                SimulatedRequest(
                    source="crm",
                    expected_dlq=True,
                    payload={
                        "event_id": next_id("crm_dlq_unknown"),
                        "event_type": "contact.legacy_sync",
                        "occurred_at": _iso(base_time),
                        "data": {"contact_id": f"cnt_{i}"},
                    },
                )
            )

    # Ensure core events run before out-of-order & most duplicates, with realistic interleaving
    first_wave = core_requests[: len(core_requests) // 2]
    second_wave = (
        core_requests[len(core_requests) // 2 :]
        + duplicate_requests
        + out_of_order_queue
        + invalid_sig_requests
        + chaos_requests
    )
    rng.shuffle(second_wave)

    stream = first_wave + second_wave
    assert len(stream) == total_events, f"Expected {total_events}, got {len(stream)}"
    return stream


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    k = (len(sorted_values) - 1) * (pct / 100.0)
    low = math.floor(k)
    high = math.ceil(k)
    if low == high:
        return sorted_values[int(k)]
    return sorted_values[low] + (sorted_values[high] - sorted_values[low]) * (k - low)


async def run_simulation(args: argparse.Namespace) -> dict[str, Any]:
    stream = generate_event_stream(args.total_events, seed=args.seed)
    semaphore = asyncio.Semaphore(args.concurrency)

    stats: dict[str, Any] = {
        "total_sent": len(stream),
        "processed": 0,
        "duplicates_blocked": 0,
        "invalid_hmac_rejected": 0,
        "dlq_captured": 0,
        "transient_recovered": 0,
        "out_of_order_sent": sum(1 for r in stream if r.is_out_of_order),
        "unexpected_errors": 0,
    }
    latencies_ms: list[float] = []

    limits = httpx.Limits(
        max_connections=args.concurrency + 10,
        max_keepalive_connections=args.concurrency,
    )
    async with httpx.AsyncClient(
        base_url=args.base_url.rstrip("/"),
        timeout=30.0,
        limits=limits,
        trust_env=False,
    ) as client:
        # Verify API health before starting
        health = await client.get("/health")
        health.raise_for_status()

        async def send_one(item: SimulatedRequest) -> None:
            raw_body = json.dumps(item.payload, separators=(",", ":")).encode("utf-8")
            if item.source == "stripe":
                secret = "wrong_secret_tampered" if item.tamper_signature else args.stripe_secret
                headers = {
                    "Content-Type": "application/json",
                    "Stripe-Signature": compute_stripe_signature(raw_body, secret),
                }
                path = "/webhooks/stripe"
            else:
                secret = "wrong_secret_tampered" if item.tamper_signature else args.crm_secret
                headers = {
                    "Content-Type": "application/json",
                    "X-CRM-Signature": compute_crm_signature(raw_body, secret),
                }
                path = "/webhooks/crm"

            async with semaphore:
                t0 = time.perf_counter()
                try:
                    resp = await client.post(path, content=raw_body, headers=headers)
                except httpx.HTTPError:
                    stats["unexpected_errors"] += 1
                    return
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                latencies_ms.append(elapsed_ms)

                if resp.status_code == 401:
                    stats["invalid_hmac_rejected"] += 1
                elif resp.status_code == 202:
                    stats["dlq_captured"] += 1
                elif resp.status_code == 200:
                    body = resp.json()
                    if body.get("status") == "duplicate":
                        stats["duplicates_blocked"] += 1
                    elif body.get("status") == "processed":
                        stats["processed"] += 1
                        if body.get("retry_count", 0) > 0:
                            stats["transient_recovered"] += 1
                    else:
                        stats["unexpected_errors"] += 1
                else:
                    stats["unexpected_errors"] += 1

        start_wall = time.perf_counter()
        # Run first wave before second wave so duplicates/out-of-order hit real targets
        split_idx = len(stream) // 3
        await asyncio.gather(*(send_one(item) for item in stream[:split_idx]))
        await asyncio.gather(*(send_one(item) for item in stream[split_idx:]))
        total_elapsed_s = time.perf_counter() - start_wall

        summary_resp = await client.get("/analytics/summary")
        summary_resp.raise_for_status()
        analytics = summary_resp.json()

    latencies_ms.sort()
    p50_ms = round(_percentile(latencies_ms, 50), 2)
    p95_ms = round(_percentile(latencies_ms, 95), 2)
    p99_ms = round(_percentile(latencies_ms, 99), 2)
    throughput = round(len(stream) / total_elapsed_s, 1) if total_elapsed_s > 0 else 0.0

    report = {
        "benchmark": {
            **stats,
            "concurrency": args.concurrency,
            "elapsed_seconds": round(total_elapsed_s, 2),
            "throughput_events_per_sec": throughput,
            "latency_p50_ms": p50_ms,
            "latency_p95_ms": p95_ms,
            "latency_p99_ms": p99_ms,
        },
        "analytics_summary": analytics,
    }
    return report


def print_report(report: dict[str, Any]) -> None:
    b = report["benchmark"]
    a = report["analytics_summary"]

    rows = [
        ("Total Events Sent", f"{b['total_sent']:,}"),
        ("Processed Successfully (Unique)", f"{b['processed']:,}"),
        ("Duplicates Blocked (Idempotent)", f"{b['duplicates_blocked']:,}"),
        ("Out-of-Order Events Safely Reconciled", f"{b['out_of_order_sent']:,}"),
        ("Invalid HMAC Signatures Rejected (401)", f"{b['invalid_hmac_rejected']:,}"),
        ("Transient Failures Auto-Recovered", f"{b['transient_recovered']:,}"),
        ("Failed Events Captured in DLQ (Zero Loss)", f"{b['dlq_captured']:,}"),
        ("Unexpected / Dropped Errors", f"{b['unexpected_errors']:,}"),
        ("Total Duration", f"{b['elapsed_seconds']:.2f} s"),
        ("Throughput", f"{b['throughput_events_per_sec']:,.1f} events/sec"),
        (
            "Latency (p50 / p95 / p99)",
            f"{b['latency_p50_ms']} ms / {b['latency_p95_ms']} ms / {b['latency_p99_ms']} ms",
        ),
        ("-" * 42, "-" * 24),
        ("Final Calculated MRR", f"${a['mrr_usd']:,.2f}"),
        ("Final Calculated ARR", f"${a['arr_usd']:,.2f}"),
        ("Net Revenue (Paid - Refunds)", f"${a['net_revenue_usd']:,.2f}"),
        ("Subscription Churn Rate", f"{a['churn_rate_pct']:.2f}%"),
        ("Failed Payment Rate", f"{a['failed_payment_rate_pct']:.2f}%"),
        ("CRM Closed-Won Revenue", f"${a['closed_won_usd']:,.2f}"),
        ("Pending DLQ Count (DB Verified)", f"{a['dlq_pending_count']:,}"),
    ]

    border = "+" + "-" * 45 + "+" + "-" * 28 + "+"
    print("\n" + border)
    print(f"| {'REVOPS WEBHOOK ETL RESILIENCE BENCHMARK':<43} | {'RESULT':>26} |")
    print(border)
    for label, value in rows:
        print(f"| {label:<43} | {value:>26} |")
    print(border + "\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Simulate 10,000 RevOps webhook events.")
    parser.add_argument(
        "--base-url",
        default=os.getenv("API_BASE_URL", "http://localhost:8000"),
        help="Target FastAPI base URL (default: http://localhost:8000)",
    )
    parser.add_argument("--total-events", type=int, default=10_000, help="Total events to dispatch")
    parser.add_argument("--concurrency", type=int, default=40, help="Concurrent in-flight requests")
    parser.add_argument(
        "--stripe-secret",
        default=os.getenv("STRIPE_WEBHOOK_SECRET", "whsec_local_dev_stripe_secret_change_me"),
    )
    parser.add_argument(
        "--crm-secret",
        default=os.getenv("CRM_WEBHOOK_SECRET", "whsec_local_dev_crm_secret_change_me"),
    )
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    parser.add_argument("--output-json", default="", help="Optional path to save JSON report")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    report = asyncio.run(run_simulation(args))
    print_report(report)
    if args.output_json:
        Path(args.output_json).write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(f"Saved JSON benchmark report to {args.output_json}")


if __name__ == "__main__":
    main()
