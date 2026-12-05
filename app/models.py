"""Pydantic request and response models for webhooks, DLQ replay, and analytics."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field


class WebhookResponse(BaseModel):
    """Standard response returned by webhook ingestion endpoints."""

    status: Literal["processed", "duplicate", "dead_lettered"]
    event_id: str
    source: Literal["stripe", "crm"]
    event_type: str | None = None
    idempotent: bool = False
    retry_count: int = 0
    reason: str | None = None


class DLQReplayRequest(BaseModel):
    """Request parameters for replaying dead-lettered events."""

    event_ids: list[str] | None = Field(
        default=None,
        description="Optional list of specific event_ids to replay. Omit to replay pending events.",
    )
    source: Literal["stripe", "crm"] | None = Field(
        default=None,
        description="Optional filter by webhook source.",
    )
    limit: int = Field(default=100, ge=1, le=1000)
    payload_overrides: dict[str, dict[str, Any]] = Field(
        default_factory=dict,
        description="Optional map of event_id -> patched payload for fixing corrupted records.",
    )


class DLQReplayItemResult(BaseModel):
    """Per-event replay outcome."""

    event_id: str
    source: str
    status: Literal["replayed", "failed", "skipped"]
    reason: str | None = None


class DLQReplayResponse(BaseModel):
    """Summary of a DLQ replay execution."""

    attempted: int
    replayed: int
    failed: int
    results: list[DLQReplayItemResult]


class DLQEventRecord(BaseModel):
    """Serialized view of a dead_letter_events row."""

    id: int
    event_id: str
    source: str
    event_type: str | None
    failure_reason: str
    failure_category: str
    retry_count: int
    status: str
    first_failed_at: datetime
    last_failed_at: datetime
    replayed_at: datetime | None = None


class RevenueAnalyticsSummary(BaseModel):
    """Executive RevOps metrics calculated directly from PostgreSQL analytics_marts."""

    active_subscriptions: int
    canceled_subscriptions: int
    past_due_subscriptions: int
    total_subscriptions: int
    mrr_usd: float
    arr_usd: float
    churn_rate_pct: float

    total_invoices: int
    paid_invoices: int
    failed_invoices: int
    gross_revenue_usd: float
    total_refunds_usd: float
    net_revenue_usd: float
    failed_payment_amount_usd: float
    failed_payment_rate_pct: float

    total_deals: int
    closed_won_deals: int
    closed_lost_deals: int
    open_pipeline_usd: float
    closed_won_usd: float
    win_rate_pct: float

    total_raw_events: int
    processed_events: int
    failed_events: int
    replayed_events: int
    dlq_pending_count: int
    dlq_replayed_count: int
    dlq_total_count: int
