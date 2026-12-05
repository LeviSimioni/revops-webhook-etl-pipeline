"""Automated Slack/Discord webhook alerting with local dry-run support."""

from __future__ import annotations

import logging
from collections import deque
from datetime import UTC, datetime
from typing import Any

import httpx

from app.config import Settings

logger = logging.getLogger(__name__)


class AlertDispatcher:
    """Formats and dispatches operational alerts to Slack or Discord webhooks."""

    def __init__(self, settings: Settings, http_client: httpx.AsyncClient | None = None) -> None:
        self._settings = settings
        self._external_client = http_client is not None
        self._client = http_client or httpx.AsyncClient(timeout=5.0)
        self.sent_count: int = 0
        self.recent_alerts: deque[dict[str, Any]] = deque(maxlen=100)

    async def close(self) -> None:
        """Close internally managed HTTP client."""
        if not self._external_client:
            await self._client.aclose()

    @property
    def is_dry_run(self) -> bool:
        """Return True when alerts should be logged locally instead of sent over HTTP."""
        return self._settings.alert_dry_run or not self._settings.alert_webhook_url.strip()

    def _resolve_provider(self) -> str:
        url = self._settings.alert_webhook_url.lower()
        if "discord.com/api/webhooks" in url or "discordapp.com/api/webhooks" in url:
            return "discord"
        return self._settings.alert_provider

    def build_high_value_failure_payload(
        self,
        *,
        event_id: str,
        invoice_id: str,
        customer_id: str,
        amount_due_usd: float,
        failure_code: str | None,
    ) -> dict[str, Any]:
        """Build Slack or Discord payload for a high-value failed invoice payment."""
        provider = self._resolve_provider()
        code = failure_code or "unknown"
        title = f"High-Value Invoice Payment Failed (${amount_due_usd:,.2f} USD)"
        now_iso = datetime.now(UTC).isoformat()

        if provider == "discord":
            return {
                "content": f"**{title}**",
                "embeds": [
                    {
                        "title": title,
                        "color": 15158332,  # Red
                        "fields": [
                            {"name": "Invoice ID", "value": f"`{invoice_id}`", "inline": True},
                            {"name": "Customer ID", "value": f"`{customer_id}`", "inline": True},
                            {
                                "name": "Amount Due",
                                "value": f"${amount_due_usd:,.2f} USD",
                                "inline": True,
                            },
                            {"name": "Failure Code", "value": f"`{code}`", "inline": True},
                            {"name": "Event ID", "value": f"`{event_id}`", "inline": False},
                        ],
                        "timestamp": now_iso,
                    }
                ],
            }

        return {
            "text": f":rotating_light: {title} | invoice={invoice_id} customer={customer_id}",
            "blocks": [
                {
                    "type": "header",
                    "text": {"type": "plain_text", "text": title},
                },
                {
                    "type": "section",
                    "fields": [
                        {"type": "mrkdwn", "text": f"*Invoice ID:*\n`{invoice_id}`"},
                        {"type": "mrkdwn", "text": f"*Customer ID:*\n`{customer_id}`"},
                        {"type": "mrkdwn", "text": f"*Amount Due:*\n${amount_due_usd:,.2f} USD"},
                        {"type": "mrkdwn", "text": f"*Failure Code:*\n`{code}`"},
                    ],
                },
                {
                    "type": "context",
                    "elements": [
                        {
                            "type": "mrkdwn",
                            "text": f"Event `{event_id}` • Triggered at {now_iso}",
                        }
                    ],
                },
            ],
        }

    def build_dlq_payload(
        self,
        *,
        event_id: str,
        source: str,
        event_type: str | None,
        failure_category: str,
        failure_reason: str,
        retry_count: int,
    ) -> dict[str, Any]:
        """Build Slack or Discord payload when an event is routed to the Dead-Letter Queue."""
        provider = self._resolve_provider()
        title = f"Webhook Event Routed to DLQ ({source.upper()})"
        now_iso = datetime.now(UTC).isoformat()
        ev_type = event_type or "unknown"

        if provider == "discord":
            return {
                "content": f"**{title}**",
                "embeds": [
                    {
                        "title": title,
                        "color": 16753920,  # Orange
                        "fields": [
                            {"name": "Event ID", "value": f"`{event_id}`", "inline": True},
                            {"name": "Source", "value": f"`{source}`", "inline": True},
                            {"name": "Event Type", "value": f"`{ev_type}`", "inline": True},
                            {"name": "Category", "value": f"`{failure_category}`", "inline": True},
                            {"name": "Retries", "value": str(retry_count), "inline": True},
                            {"name": "Reason", "value": failure_reason[:500], "inline": False},
                        ],
                        "timestamp": now_iso,
                    }
                ],
            }

        return {
            "text": f":warning: {title} | event={event_id} category={failure_category}",
            "blocks": [
                {
                    "type": "header",
                    "text": {"type": "plain_text", "text": title},
                },
                {
                    "type": "section",
                    "fields": [
                        {"type": "mrkdwn", "text": f"*Event ID:*\n`{event_id}`"},
                        {"type": "mrkdwn", "text": f"*Source / Type:*\n`{source}` / `{ev_type}`"},
                        {"type": "mrkdwn", "text": f"*Category:*\n`{failure_category}`"},
                        {"type": "mrkdwn", "text": f"*Retries:*\n{retry_count}"},
                    ],
                },
                {
                    "type": "section",
                    "text": {
                        "type": "mrkdwn",
                        "text": f"*Failure Reason:*\n```{failure_reason[:500]}```",
                    },
                },
                {
                    "type": "context",
                    "elements": [
                        {
                            "type": "mrkdwn",
                            "text": (f"Replay via `POST /webhooks/dlq/replay` • {now_iso}"),
                        }
                    ],
                },
            ],
        }

    async def dispatch(self, alert_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Deliver alert payload via HTTP webhook or log locally in dry-run mode."""
        record = {
            "alert_type": alert_type,
            "provider": self._resolve_provider(),
            "dry_run": self.is_dry_run,
            "payload": payload,
            "dispatched_at": datetime.now(UTC).isoformat(),
        }
        self.sent_count += 1
        self.recent_alerts.append(record)

        if self.is_dry_run:
            logger.info(
                "alert_dispatched_dry_run",
                extra={
                    "alert_type": alert_type,
                    "provider": record["provider"],
                    "alert_payload": payload,
                },
            )
            return record

        try:
            response = await self._client.post(self._settings.alert_webhook_url, json=payload)
            response.raise_for_status()
            logger.info(
                "alert_dispatched",
                extra={
                    "alert_type": alert_type,
                    "provider": record["provider"],
                    "status_code": response.status_code,
                },
            )
        except httpx.HTTPError as exc:
            logger.error(
                "alert_dispatch_failed",
                extra={
                    "alert_type": alert_type,
                    "provider": record["provider"],
                    "error": str(exc),
                },
            )
        return record

    async def notify_high_value_payment_failure(
        self,
        *,
        event_id: str,
        invoice_id: str,
        customer_id: str,
        amount_due_usd: float,
        failure_code: str | None,
    ) -> dict[str, Any] | None:
        """Send an alert when a failed invoice exceeds the configured USD threshold."""
        if amount_due_usd < self._settings.high_value_failure_threshold_usd:
            return None

        payload = self.build_high_value_failure_payload(
            event_id=event_id,
            invoice_id=invoice_id,
            customer_id=customer_id,
            amount_due_usd=amount_due_usd,
            failure_code=failure_code,
        )
        return await self.dispatch("high_value_payment_failure", payload)

    async def notify_dlq_event(
        self,
        *,
        event_id: str,
        source: str,
        event_type: str | None,
        failure_category: str,
        failure_reason: str,
        retry_count: int,
    ) -> dict[str, Any]:
        """Send an alert whenever a webhook event is captured in the Dead-Letter Queue."""
        payload = self.build_dlq_payload(
            event_id=event_id,
            source=source,
            event_type=event_type,
            failure_category=failure_category,
            failure_reason=failure_reason,
            retry_count=retry_count,
        )
        return await self.dispatch("dlq_captured", payload)
