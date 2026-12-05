"""3-layer PostgreSQL ETL ingestion engine with idempotency, backoff retries, and DLQ replay."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import random
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

import psycopg
from psycopg.types.json import Jsonb

from app.alerts import AlertDispatcher
from app.config import Settings
from app.db import Database
from app.models import (
    DLQEventRecord,
    DLQReplayItemResult,
    DLQReplayRequest,
    DLQReplayResponse,
    RevenueAnalyticsSummary,
    WebhookResponse,
)

logger = logging.getLogger(__name__)

VALID_SUBSCRIPTION_STATUSES = {"active", "past_due", "canceled", "trialing"}
VALID_PLAN_INTERVALS = {"month", "year"}
VALID_DEAL_STAGES = {"qualification", "proposal", "negotiation", "closed_won", "closed_lost"}


class TransientProcessingError(Exception):
    """Retryable error such as a transient database failure or simulated chaos fault."""


class NonRetryableEventError(Exception):
    """Non-retryable schema, validation, or unknown event error routed straight to DLQ."""

    def __init__(
        self,
        message: str,
        category: Literal[
            "validation_error",
            "transformation_error",
            "unknown_event_type",
        ] = "validation_error",
    ) -> None:
        super().__init__(message)
        self.category = category


def _parse_timestamp(value: Any, *, default_now: bool = False) -> datetime:
    """Parse Unix epoch seconds or ISO-8601 string into a UTC-aware datetime."""
    if value is None:
        if default_now:
            return datetime.now(UTC)
        raise NonRetryableEventError("Missing required timestamp field", "validation_error")

    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)

    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), tz=UTC)

    if isinstance(value, str):
        cleaned = value.strip()
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(cleaned)
        except ValueError as exc:
            raise NonRetryableEventError(
                f"Invalid ISO-8601 timestamp: {value!r}", "validation_error"
            ) from exc
        return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)

    raise NonRetryableEventError(
        f"Unsupported timestamp format: {type(value).__name__}", "validation_error"
    )


def _require_str(obj: dict[str, Any], key: str) -> str:
    value = obj.get(key)
    if not isinstance(value, str) or not value.strip():
        raise NonRetryableEventError(f"Missing or invalid string field '{key}'", "validation_error")
    return value.strip()


def _require_non_negative_int(obj: dict[str, Any], key: str) -> int:
    value = obj.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise NonRetryableEventError(
            f"Field '{key}' must be a non-negative integer", "validation_error"
        )
    return value


def _require_non_negative_decimal(obj: dict[str, Any], key: str) -> Decimal:
    value = obj.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        raise NonRetryableEventError(
            f"Field '{key}' must be a non-negative number", "validation_error"
        )
    try:
        dec = Decimal(str(value)).quantize(Decimal("0.01"))
    except Exception as exc:
        raise NonRetryableEventError(
            f"Invalid decimal value for '{key}'", "validation_error"
        ) from exc
    if dec < 0:
        raise NonRetryableEventError(f"Field '{key}' cannot be negative", "validation_error")
    return dec


def _sanitize_headers(headers: dict[str, str]) -> dict[str, str]:
    """Strip sensitive auth headers before persisting request metadata in DLQ."""
    blocked = {"authorization", "cookie", "x-api-key"}
    return {k.lower(): v for k, v in headers.items() if k.lower() not in blocked}


class WebhookETLService:
    """Coordinates raw ingestion, retries, staging upserts, DLQ replay, and mart queries."""

    def __init__(
        self,
        db: Database,
        settings: Settings,
        alerts: AlertDispatcher,
    ) -> None:
        self._db = db
        self._settings = settings
        self._alerts = alerts

    async def ingest_webhook(
        self,
        *,
        source: Literal["stripe", "crm"],
        raw_body: bytes,
        headers: dict[str, str],
    ) -> WebhookResponse:
        """Ingest a verified webhook with idempotency, backoff retries, and DLQ capture."""
        safe_headers = _sanitize_headers(headers)

        # 1. Decode JSON body; capture malformed JSON directly into DLQ without silent loss
        try:
            payload = json.loads(raw_body.decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("Webhook payload must be a JSON object")
        except Exception as exc:
            synthetic_id = f"malformed_{source}_{hashlib.sha256(raw_body).hexdigest()[:16]}"
            await self._capture_dlq_without_raw(
                event_id=synthetic_id,
                source=source,
                event_type=None,
                raw_payload={"raw_body": raw_body.decode("utf-8", errors="replace")},
                headers=safe_headers,
                failure_category="validation_error",
                failure_reason=f"Invalid JSON payload: {exc}",
                retry_count=0,
            )
            return WebhookResponse(
                status="dead_lettered",
                event_id=synthetic_id,
                source=source,
                reason=f"Invalid JSON payload: {exc}",
            )

        # 2. Extract envelope identifiers
        event_id = self._extract_event_id(source, payload)
        event_type = self._extract_event_type(source, payload)

        if not event_id:
            synthetic_id = f"missing_id_{source}_{hashlib.sha256(raw_body).hexdigest()[:16]}"
            await self._capture_dlq_without_raw(
                event_id=synthetic_id,
                source=source,
                event_type=event_type,
                raw_payload=payload,
                headers=safe_headers,
                failure_category="validation_error",
                failure_reason="Missing required event identifier ('id' or 'event_id')",
                retry_count=0,
            )
            return WebhookResponse(
                status="dead_lettered",
                event_id=synthetic_id,
                source=source,
                event_type=event_type,
                reason="Missing required event identifier",
            )

        try:
            event_created_at = self._extract_event_timestamp(source, payload)
        except NonRetryableEventError:
            event_created_at = datetime.now(UTC)

        # 3. Atomic database-enforced idempotency check in raw_events
        inserted = await self._insert_raw_event_idempotent(
            event_id=event_id,
            source=source,
            event_type=event_type or "unknown",
            event_created_at=event_created_at,
            payload=payload,
        )
        if not inserted:
            logger.info(
                "webhook_duplicate_blocked",
                extra={"event_id": event_id, "source": source, "event_type": event_type},
            )
            return WebhookResponse(
                status="duplicate",
                event_id=event_id,
                source=source,
                event_type=event_type,
                idempotent=True,
            )

        # 4. Execute Layer 2 staging transform with exponential backoff retry on transient faults
        return await self._process_with_retries(
            event_id=event_id,
            source=source,
            event_type=event_type,
            event_created_at=event_created_at,
            payload=payload,
            headers=safe_headers,
        )

    @staticmethod
    def _extract_event_id(source: str, payload: dict[str, Any]) -> str | None:
        raw_id = payload.get("id") if source == "stripe" else payload.get("event_id")
        if raw_id is None:
            raw_id = payload.get("event_id") or payload.get("id")
        if isinstance(raw_id, str) and raw_id.strip():
            return raw_id.strip()
        return None

    @staticmethod
    def _extract_event_type(source: str, payload: dict[str, Any]) -> str | None:
        raw_type = payload.get("type") if source == "stripe" else payload.get("event_type")
        if raw_type is None:
            raw_type = payload.get("event_type") or payload.get("type")
        if isinstance(raw_type, str) and raw_type.strip():
            return raw_type.strip()
        return None

    @staticmethod
    def _extract_event_timestamp(source: str, payload: dict[str, Any]) -> datetime:
        raw_ts = payload.get("created") if source == "stripe" else payload.get("occurred_at")
        if raw_ts is None:
            raw_ts = payload.get("occurred_at") or payload.get("created")
        return _parse_timestamp(raw_ts, default_now=True)

    async def _insert_raw_event_idempotent(
        self,
        *,
        event_id: str,
        source: str,
        event_type: str,
        event_created_at: datetime,
        payload: dict[str, Any],
    ) -> bool:
        """Insert event into raw_events; returns False if event_id already exists."""
        async with self._db.pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    INSERT INTO raw_events (
                        event_id, source, event_type, event_created_at,
                        payload, signature_valid, status
                    )
                    VALUES (%s, %s, %s, %s, %s, TRUE, 'received')
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING id
                    """,
                    (event_id, source, event_type, event_created_at, Jsonb(payload)),
                )
                row = await cur.fetchone()
            await conn.commit()
            return row is not None

    async def _process_with_retries(
        self,
        *,
        event_id: str,
        source: Literal["stripe", "crm"],
        event_type: str | None,
        event_created_at: datetime,
        payload: dict[str, Any],
        headers: dict[str, str],
    ) -> WebhookResponse:
        max_attempts = max(1, self._settings.retry_max_attempts)
        base_delay_sec = self._settings.retry_base_delay_ms / 1000.0

        simulated_failures = 0
        if self._settings.allow_chaos_testing:
            raw_sim = payload.get("_simulate_transient_failures") or headers.get(
                "x-simulate-transient-failures"
            )
            if raw_sim is not None:
                try:
                    simulated_failures = max(0, int(raw_sim))
                except (TypeError, ValueError):
                    simulated_failures = 0

        last_error: Exception | None = None

        for attempt in range(max_attempts):
            try:
                if simulated_failures > 0 and attempt < simulated_failures:
                    raise TransientProcessingError(
                        "Simulated transient downstream error "
                        f"(attempt {attempt + 1}/{max_attempts})"
                    )

                post_commit_alert = await self._apply_staging_transform(
                    event_id=event_id,
                    source=source,
                    event_type=event_type,
                    event_created_at=event_created_at,
                    payload=payload,
                    retry_count=attempt,
                    mark_replayed=False,
                )

                if post_commit_alert is not None:
                    await self._alerts.notify_high_value_payment_failure(**post_commit_alert)

                logger.info(
                    "webhook_processed",
                    extra={
                        "event_id": event_id,
                        "source": source,
                        "event_type": event_type,
                        "retry_count": attempt,
                    },
                )
                return WebhookResponse(
                    status="processed",
                    event_id=event_id,
                    source=source,
                    event_type=event_type,
                    retry_count=attempt,
                )

            except NonRetryableEventError as exc:
                await self._capture_dlq_for_raw(
                    event_id=event_id,
                    source=source,
                    event_type=event_type,
                    raw_payload=payload,
                    headers=headers,
                    failure_category=exc.category,
                    failure_reason=str(exc),
                    retry_count=attempt,
                )
                return WebhookResponse(
                    status="dead_lettered",
                    event_id=event_id,
                    source=source,
                    event_type=event_type,
                    retry_count=attempt,
                    reason=str(exc),
                )

            except (
                TransientProcessingError,
                psycopg.OperationalError,
                psycopg.errors.DeadlockDetected,
                psycopg.errors.SerializationFailure,
            ) as exc:
                last_error = exc
                logger.warning(
                    "webhook_transient_failure",
                    extra={
                        "event_id": event_id,
                        "source": source,
                        "attempt": attempt + 1,
                        "max_attempts": max_attempts,
                        "error": str(exc),
                    },
                )
                if attempt + 1 < max_attempts:
                    backoff = base_delay_sec * (2**attempt) + random.uniform(
                        0, base_delay_sec * 0.25
                    )
                    await asyncio.sleep(backoff)

            except Exception as exc:
                await self._capture_dlq_for_raw(
                    event_id=event_id,
                    source=source,
                    event_type=event_type,
                    raw_payload=payload,
                    headers=headers,
                    failure_category="transformation_error",
                    failure_reason=f"Unexpected transformation error: {exc}",
                    retry_count=attempt,
                )
                return WebhookResponse(
                    status="dead_lettered",
                    event_id=event_id,
                    source=source,
                    event_type=event_type,
                    retry_count=attempt,
                    reason=f"Unexpected transformation error: {exc}",
                )

        # Retries exhausted -> Dead-Letter Queue
        reason = f"Transient retries exhausted after {max_attempts} attempts: {last_error}"
        await self._capture_dlq_for_raw(
            event_id=event_id,
            source=source,
            event_type=event_type,
            raw_payload=payload,
            headers=headers,
            failure_category="transient_exhausted",
            failure_reason=reason,
            retry_count=max_attempts,
        )
        return WebhookResponse(
            status="dead_lettered",
            event_id=event_id,
            source=source,
            event_type=event_type,
            retry_count=max_attempts,
            reason=reason,
        )

    async def _apply_staging_transform(
        self,
        *,
        event_id: str,
        source: str,
        event_type: str | None,
        event_created_at: datetime,
        payload: dict[str, Any],
        retry_count: int,
        mark_replayed: bool,
    ) -> dict[str, Any] | None:
        """Transform and upsert a raw event into Layer 2 staging tables atomically."""
        if not event_type:
            raise NonRetryableEventError("Missing event_type in payload", "validation_error")

        post_commit_alert: dict[str, Any] | None = None

        async with self._db.pool.connection() as conn:
            async with conn.cursor() as cur:
                if source == "stripe":
                    post_commit_alert = await self._transform_stripe(
                        cur=cur,
                        event_id=event_id,
                        event_type=event_type,
                        event_created_at=event_created_at,
                        payload=payload,
                    )
                elif source == "crm":
                    await self._transform_crm(
                        cur=cur,
                        event_id=event_id,
                        event_type=event_type,
                        event_created_at=event_created_at,
                        payload=payload,
                    )
                else:
                    raise NonRetryableEventError(
                        f"Unsupported webhook source: {source!r}", "unknown_event_type"
                    )

                new_raw_status = "replayed" if mark_replayed else "processed"
                await cur.execute(
                    """
                    UPDATE raw_events
                    SET status = %s,
                        retry_count = %s,
                        error_message = NULL,
                        processed_at = NOW()
                    WHERE event_id = %s
                    """,
                    (new_raw_status, retry_count, event_id),
                )

                if mark_replayed:
                    await cur.execute(
                        """
                        UPDATE dead_letter_events
                        SET status = 'replayed',
                            replayed_at = NOW()
                        WHERE event_id = %s
                        """,
                        (event_id,),
                    )

            await conn.commit()

        return post_commit_alert

    async def _transform_stripe(
        self,
        *,
        cur: psycopg.AsyncCursor[Any],
        event_id: str,
        event_type: str,
        event_created_at: datetime,
        payload: dict[str, Any],
    ) -> dict[str, Any] | None:
        data = payload.get("data")
        if not isinstance(data, dict) or not isinstance(data.get("object"), dict):
            raise NonRetryableEventError("Stripe payload missing 'data.object'", "validation_error")
        obj: dict[str, Any] = data["object"]

        if event_type in {
            "customer.subscription.created",
            "customer.subscription.updated",
            "customer.subscription.deleted",
        }:
            await self._upsert_subscription(cur, event_id, event_type, event_created_at, obj)
            return None

        if event_type in {"invoice.created", "invoice.paid", "invoice.payment_failed"}:
            return await self._upsert_invoice(cur, event_id, event_type, event_created_at, obj)

        if event_type == "charge.refunded":
            await self._upsert_refund(cur, event_id, event_created_at, obj)
            return None

        raise NonRetryableEventError(
            f"Unsupported Stripe event type: {event_type!r}", "unknown_event_type"
        )

    async def _upsert_subscription(
        self,
        cur: psycopg.AsyncCursor[Any],
        event_id: str,
        event_type: str,
        event_created_at: datetime,
        obj: dict[str, Any],
    ) -> None:
        subscription_id = _require_str(obj, "id")
        customer_id = _require_str(obj, "customer")

        plan_obj = obj.get("plan") if isinstance(obj.get("plan"), dict) else {}
        plan_id = obj.get("plan_id") or plan_obj.get("id")
        if not isinstance(plan_id, str) or not plan_id.strip():
            raise NonRetryableEventError(
                "Subscription missing 'plan_id' or 'plan.id'", "validation_error"
            )

        plan_interval = str(obj.get("plan_interval") or plan_obj.get("interval") or "month").lower()
        if plan_interval not in VALID_PLAN_INTERVALS:
            raise NonRetryableEventError(
                f"Invalid plan interval: {plan_interval!r}", "validation_error"
            )

        raw_amount = obj.get("amount_cents")
        if raw_amount is None:
            raw_amount = plan_obj.get("amount")
        if isinstance(raw_amount, bool) or not isinstance(raw_amount, int) or raw_amount < 0:
            raise NonRetryableEventError(
                "Subscription requires non-negative integer 'amount_cents' or 'plan.amount'",
                "validation_error",
            )

        divisor = Decimal("100") if plan_interval == "month" else Decimal("1200")
        monthly_amount_usd = (Decimal(raw_amount) / divisor).quantize(Decimal("0.01"))
        currency = str(obj.get("currency", "usd")).lower()

        status = (
            "canceled"
            if event_type == "customer.subscription.deleted"
            else str(obj.get("status", "active")).lower()
        )
        if status not in VALID_SUBSCRIPTION_STATUSES:
            raise NonRetryableEventError(
                f"Invalid subscription status: {status!r}", "validation_error"
            )

        started_at = (
            _parse_timestamp(obj["started_at"])
            if obj.get("started_at") is not None
            else event_created_at
        )
        canceled_at = (
            _parse_timestamp(obj["canceled_at"])
            if obj.get("canceled_at") is not None
            else (event_created_at if status == "canceled" else None)
        )

        # Out-of-order monotonic upsert: only overwrite if this event is newer or equal
        await cur.execute(
            """
            INSERT INTO staging.stg_subscriptions (
                subscription_id, customer_id, plan_id, plan_interval,
                amount_cents, monthly_amount_usd, currency, status,
                started_at, canceled_at, last_event_id, last_event_at, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (subscription_id) DO UPDATE SET
                customer_id        = EXCLUDED.customer_id,
                plan_id            = EXCLUDED.plan_id,
                plan_interval      = EXCLUDED.plan_interval,
                amount_cents       = EXCLUDED.amount_cents,
                monthly_amount_usd = EXCLUDED.monthly_amount_usd,
                currency           = EXCLUDED.currency,
                status             = EXCLUDED.status,
                started_at         = COALESCE(
                                         staging.stg_subscriptions.started_at,
                                         EXCLUDED.started_at
                                     ),
                canceled_at        = COALESCE(
                                         EXCLUDED.canceled_at,
                                         staging.stg_subscriptions.canceled_at
                                     ),
                last_event_id      = EXCLUDED.last_event_id,
                last_event_at      = EXCLUDED.last_event_at,
                updated_at         = NOW()
            WHERE EXCLUDED.last_event_at >= staging.stg_subscriptions.last_event_at
            """,
            (
                subscription_id,
                customer_id,
                plan_id.strip(),
                plan_interval,
                raw_amount,
                monthly_amount_usd,
                currency,
                status,
                started_at,
                canceled_at,
                event_id,
                event_created_at,
            ),
        )

    async def _upsert_invoice(
        self,
        cur: psycopg.AsyncCursor[Any],
        event_id: str,
        event_type: str,
        event_created_at: datetime,
        obj: dict[str, Any],
    ) -> dict[str, Any] | None:
        invoice_id = _require_str(obj, "id")
        customer_id = _require_str(obj, "customer")
        subscription_id = obj.get("subscription")
        amount_due_cents = _require_non_negative_int(obj, "amount_due")
        amount_due_usd = (Decimal(amount_due_cents) / Decimal("100")).quantize(Decimal("0.01"))

        if event_type == "invoice.paid":
            raw_paid = obj.get("amount_paid", amount_due_cents)
            if isinstance(raw_paid, bool) or not isinstance(raw_paid, int) or raw_paid < 0:
                raise NonRetryableEventError(
                    "Field 'amount_paid' must be a non-negative integer", "validation_error"
                )
            amount_paid_usd = (Decimal(raw_paid) / Decimal("100")).quantize(Decimal("0.01"))
            status = "paid"
            failure_code = None
            paid_at = (
                _parse_timestamp(obj["paid_at"])
                if obj.get("paid_at") is not None
                else event_created_at
            )
        elif event_type == "invoice.payment_failed":
            amount_paid_usd = Decimal("0.00")
            status = "payment_failed"
            failure_code = str(obj.get("failure_code") or "card_declined")
            paid_at = None
        else:
            amount_paid_usd = Decimal("0.00")
            status = "open"
            failure_code = None
            paid_at = None

        currency = str(obj.get("currency", "usd")).lower()
        invoice_created_at = (
            _parse_timestamp(obj["created"]) if obj.get("created") is not None else event_created_at
        )

        await cur.execute(
            """
            INSERT INTO staging.stg_invoices (
                invoice_id, subscription_id, customer_id,
                amount_due_usd, amount_paid_usd, refund_amount_usd,
                currency, status, failure_code, invoice_created_at,
                paid_at, last_event_id, last_event_at, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, 0.00, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (invoice_id) DO UPDATE SET
                subscription_id    = COALESCE(
                                         EXCLUDED.subscription_id,
                                         staging.stg_invoices.subscription_id
                                     ),
                customer_id        = EXCLUDED.customer_id,
                amount_due_usd     = GREATEST(
                                         staging.stg_invoices.amount_due_usd,
                                         EXCLUDED.amount_due_usd
                                     ),
                amount_paid_usd    = CASE
                                        WHEN EXCLUDED.status = 'paid' THEN EXCLUDED.amount_paid_usd
                                        ELSE staging.stg_invoices.amount_paid_usd
                                     END,
                refund_amount_usd  = GREATEST(
                                         staging.stg_invoices.refund_amount_usd,
                                         EXCLUDED.refund_amount_usd
                                     ),
                currency           = EXCLUDED.currency,
                status             = CASE
                                        WHEN staging.stg_invoices.refund_amount_usd
                                             >= EXCLUDED.amount_paid_usd
                                             AND staging.stg_invoices.refund_amount_usd > 0
                                        THEN 'refunded'
                                        ELSE EXCLUDED.status
                                     END,
                failure_code       = EXCLUDED.failure_code,
                paid_at            = COALESCE(EXCLUDED.paid_at, staging.stg_invoices.paid_at),
                last_event_id      = EXCLUDED.last_event_id,
                last_event_at      = EXCLUDED.last_event_at,
                updated_at         = NOW()
            WHERE EXCLUDED.last_event_at >= staging.stg_invoices.last_event_at
            """,
            (
                invoice_id,
                subscription_id,
                customer_id,
                amount_due_usd,
                amount_paid_usd,
                currency,
                status,
                failure_code,
                invoice_created_at,
                paid_at,
                event_id,
                event_created_at,
            ),
        )

        if event_type == "invoice.payment_failed":
            return {
                "event_id": event_id,
                "invoice_id": invoice_id,
                "customer_id": customer_id,
                "amount_due_usd": float(amount_due_usd),
                "failure_code": failure_code,
            }
        return None

    async def _upsert_refund(
        self,
        cur: psycopg.AsyncCursor[Any],
        event_id: str,
        event_created_at: datetime,
        obj: dict[str, Any],
    ) -> None:
        invoice_id = _require_str(obj, "invoice")
        customer_id = _require_str(obj, "customer")
        amount_refunded_cents = _require_non_negative_int(obj, "amount_refunded")
        amount_cents = _require_non_negative_int(obj, "amount")
        refund_usd = (Decimal(amount_refunded_cents) / Decimal("100")).quantize(Decimal("0.01"))
        amount_usd = (Decimal(amount_cents) / Decimal("100")).quantize(Decimal("0.01"))
        currency = str(obj.get("currency", "usd")).lower()

        await cur.execute(
            """
            INSERT INTO staging.stg_invoices (
                invoice_id, customer_id, amount_due_usd, amount_paid_usd,
                refund_amount_usd, currency, status, invoice_created_at,
                last_event_id, last_event_at, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, 'refunded', %s, %s, %s, NOW())
            ON CONFLICT (invoice_id) DO UPDATE SET
                refund_amount_usd = GREATEST(
                                        staging.stg_invoices.refund_amount_usd,
                                        EXCLUDED.refund_amount_usd
                                    ),
                status            = CASE
                                        WHEN GREATEST(
                                                 staging.stg_invoices.refund_amount_usd,
                                                 EXCLUDED.refund_amount_usd
                                             ) >= staging.stg_invoices.amount_paid_usd
                                             AND staging.stg_invoices.amount_paid_usd > 0
                                        THEN 'refunded'
                                        ELSE staging.stg_invoices.status
                                    END,
                last_event_id     = EXCLUDED.last_event_id,
                last_event_at     = GREATEST(
                                        staging.stg_invoices.last_event_at,
                                        EXCLUDED.last_event_at
                                    ),
                updated_at        = NOW()
            """,
            (
                invoice_id,
                customer_id,
                amount_usd,
                amount_usd,
                refund_usd,
                currency,
                event_created_at,
                event_id,
                event_created_at,
            ),
        )

    async def _transform_crm(
        self,
        *,
        cur: psycopg.AsyncCursor[Any],
        event_id: str,
        event_type: str,
        event_created_at: datetime,
        payload: dict[str, Any],
    ) -> None:
        if event_type not in {
            "deal.created",
            "deal.updated",
            "deal.closed_won",
            "deal.closed_lost",
        }:
            raise NonRetryableEventError(
                f"Unsupported CRM event type: {event_type!r}", "unknown_event_type"
            )

        data = payload.get("data")
        if not isinstance(data, dict):
            raise NonRetryableEventError("CRM payload missing 'data' object", "validation_error")

        deal_id = _require_str(data, "deal_id")
        account_id = _require_str(data, "account_id")
        deal_name = _require_str(data, "deal_name")
        amount_usd = _require_non_negative_decimal(data, "amount_usd")

        if event_type == "deal.closed_won":
            stage = "closed_won"
        elif event_type == "deal.closed_lost":
            stage = "closed_lost"
        else:
            stage = str(data.get("stage", "qualification")).lower()

        if stage not in VALID_DEAL_STAGES:
            raise NonRetryableEventError(f"Invalid CRM deal stage: {stage!r}", "validation_error")

        customer_id = data.get("customer_id")
        owner_email = data.get("owner_email")
        closed_at = (
            _parse_timestamp(data["closed_at"])
            if data.get("closed_at") is not None
            else (event_created_at if stage in {"closed_won", "closed_lost"} else None)
        )

        await cur.execute(
            """
            INSERT INTO staging.stg_crm_deals (
                deal_id, account_id, customer_id, deal_name,
                stage, amount_usd, owner_email, closed_at,
                last_event_id, last_event_at, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (deal_id) DO UPDATE SET
                account_id    = EXCLUDED.account_id,
                customer_id   = COALESCE(EXCLUDED.customer_id, staging.stg_crm_deals.customer_id),
                deal_name     = EXCLUDED.deal_name,
                stage         = EXCLUDED.stage,
                amount_usd    = EXCLUDED.amount_usd,
                owner_email   = COALESCE(EXCLUDED.owner_email, staging.stg_crm_deals.owner_email),
                closed_at     = COALESCE(EXCLUDED.closed_at, staging.stg_crm_deals.closed_at),
                last_event_id = EXCLUDED.last_event_id,
                last_event_at = EXCLUDED.last_event_at,
                updated_at    = NOW()
            WHERE EXCLUDED.last_event_at >= staging.stg_crm_deals.last_event_at
            """,
            (
                deal_id,
                account_id,
                customer_id,
                deal_name,
                stage,
                amount_usd,
                owner_email,
                closed_at,
                event_id,
                event_created_at,
            ),
        )

    async def _capture_dlq_for_raw(
        self,
        *,
        event_id: str,
        source: str,
        event_type: str | None,
        raw_payload: dict[str, Any],
        headers: dict[str, str],
        failure_category: str,
        failure_reason: str,
        retry_count: int,
    ) -> None:
        async with self._db.pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE raw_events
                    SET status = 'failed',
                        retry_count = %s,
                        error_message = %s
                    WHERE event_id = %s
                    """,
                    (retry_count, failure_reason, event_id),
                )
                await cur.execute(
                    """
                    INSERT INTO dead_letter_events (
                        event_id, source, event_type, raw_payload, headers,
                        failure_reason, failure_category, retry_count, status
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'pending')
                    ON CONFLICT (event_id) DO UPDATE SET
                        failure_reason   = EXCLUDED.failure_reason,
                        failure_category = EXCLUDED.failure_category,
                        retry_count      = EXCLUDED.retry_count,
                        last_failed_at   = NOW(),
                        status           = 'pending'
                    """,
                    (
                        event_id,
                        source,
                        event_type,
                        Jsonb(raw_payload),
                        Jsonb(headers),
                        failure_reason,
                        failure_category,
                        retry_count,
                    ),
                )
            await conn.commit()

        logger.error(
            "webhook_routed_to_dlq",
            extra={
                "event_id": event_id,
                "source": source,
                "event_type": event_type,
                "failure_category": failure_category,
                "failure_reason": failure_reason,
                "retry_count": retry_count,
            },
        )
        await self._alerts.notify_dlq_event(
            event_id=event_id,
            source=source,
            event_type=event_type,
            failure_category=failure_category,
            failure_reason=failure_reason,
            retry_count=retry_count,
        )

    async def _capture_dlq_without_raw(
        self,
        *,
        event_id: str,
        source: str,
        event_type: str | None,
        raw_payload: dict[str, Any],
        headers: dict[str, str],
        failure_category: str,
        failure_reason: str,
        retry_count: int,
    ) -> None:
        async with self._db.pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    INSERT INTO dead_letter_events (
                        event_id, source, event_type, raw_payload, headers,
                        failure_reason, failure_category, retry_count, status
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'pending')
                    ON CONFLICT (event_id) DO UPDATE SET
                        failure_reason = EXCLUDED.failure_reason,
                        last_failed_at = NOW()
                    """,
                    (
                        event_id,
                        source,
                        event_type,
                        Jsonb(raw_payload),
                        Jsonb(headers),
                        failure_reason,
                        failure_category,
                        retry_count,
                    ),
                )
            await conn.commit()

        await self._alerts.notify_dlq_event(
            event_id=event_id,
            source=source,
            event_type=event_type,
            failure_category=failure_category,
            failure_reason=failure_reason,
            retry_count=retry_count,
        )

    async def list_dlq_events(
        self,
        *,
        status: str | None = "pending",
        limit: int = 50,
    ) -> list[DLQEventRecord]:
        """List events currently stored in the Dead-Letter Queue."""
        async with self._db.pool.connection() as conn, conn.cursor() as cur:
            if status:
                await cur.execute(
                    """
                        SELECT id, event_id, source, event_type, failure_reason,
                               failure_category, retry_count, status,
                               first_failed_at, last_failed_at, replayed_at
                        FROM dead_letter_events
                        WHERE status = %s
                        ORDER BY first_failed_at ASC
                        LIMIT %s
                        """,
                    (status, limit),
                )
            else:
                await cur.execute(
                    """
                        SELECT id, event_id, source, event_type, failure_reason,
                               failure_category, retry_count, status,
                               first_failed_at, last_failed_at, replayed_at
                        FROM dead_letter_events
                        ORDER BY first_failed_at DESC
                        LIMIT %s
                        """,
                    (limit,),
                )
            rows = await cur.fetchall()
        return [DLQEventRecord(**row) for row in rows]

    async def replay_dlq(self, request: DLQReplayRequest) -> DLQReplayResponse:
        """Safely reprocess pending DLQ events into Layer 2 staging tables."""
        conditions = ["status = 'pending'"]
        params: list[Any] = []

        if request.event_ids:
            conditions.append("event_id = ANY(%s)")
            params.append(request.event_ids)
        if request.source:
            conditions.append("source = %s")
            params.append(request.source)

        params.append(request.limit)
        where_clause = " AND ".join(conditions)

        async with self._db.pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(
                f"""
                    SELECT event_id, source, event_type, raw_payload, retry_count
                    FROM dead_letter_events
                    WHERE {where_clause}
                    ORDER BY first_failed_at ASC
                    LIMIT %s
                    """,
                tuple(params),
            )
            rows = await cur.fetchall()

        results: list[DLQReplayItemResult] = []
        replayed_count = 0
        failed_count = 0

        for row in rows:
            event_id: str = row["event_id"]
            source: str = row["source"]
            payload = dict(request.payload_overrides.get(event_id, row["raw_payload"]))
            payload.pop("_simulate_transient_failures", None)

            event_type = self._extract_event_type(source, payload) or row["event_type"]
            try:
                event_created_at = self._extract_event_timestamp(source, payload)
                post_commit_alert = await self._apply_staging_transform(
                    event_id=event_id,
                    source=source,
                    event_type=event_type,
                    event_created_at=event_created_at,
                    payload=payload,
                    retry_count=int(row["retry_count"]) + 1,
                    mark_replayed=True,
                )
                if post_commit_alert is not None:
                    await self._alerts.notify_high_value_payment_failure(**post_commit_alert)

                replayed_count += 1
                results.append(
                    DLQReplayItemResult(event_id=event_id, source=source, status="replayed")
                )
            except Exception as exc:
                failed_count += 1
                async with self._db.pool.connection() as conn:
                    async with conn.cursor() as cur:
                        await cur.execute(
                            """
                            UPDATE dead_letter_events
                            SET retry_count = retry_count + 1,
                                failure_reason = %s,
                                last_failed_at = NOW()
                            WHERE event_id = %s
                            """,
                            (str(exc), event_id),
                        )
                    await conn.commit()
                results.append(
                    DLQReplayItemResult(
                        event_id=event_id,
                        source=source,
                        status="failed",
                        reason=str(exc),
                    )
                )

        logger.info(
            "dlq_replay_completed",
            extra={
                "attempted": len(rows),
                "replayed": replayed_count,
                "failed": failed_count,
            },
        )
        return DLQReplayResponse(
            attempted=len(rows),
            replayed=replayed_count,
            failed=failed_count,
            results=results,
        )

    async def get_analytics_summary(self) -> RevenueAnalyticsSummary:
        """Query the unified PostgreSQL BI mart view for RevOps executive metrics."""
        async with self._db.pool.connection() as conn, conn.cursor() as cur:
            await cur.execute("SELECT * FROM analytics_marts.mart_revops_summary")
            row = await cur.fetchone()
            if not row:
                raise RuntimeError("analytics_marts.mart_revops_summary returned no rows")
        return RevenueAnalyticsSummary(**row)
