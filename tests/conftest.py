"""Shared pytest fixtures for PostgreSQL-backed webhook ETL integration tests."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from app.config import Settings
from app.main import create_app
from app.security import compute_crm_signature, compute_stripe_signature

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


@pytest.fixture(scope="session")
def event_loop_policy() -> asyncio.AbstractEventLoopPolicy:
    """Use SelectorEventLoop on Windows for psycopg3 async compatibility."""
    if sys.platform == "win32":
        return asyncio.WindowsSelectorEventLoopPolicy()
    return asyncio.DefaultEventLoopPolicy()


TEST_STRIPE_SECRET = os.getenv("STRIPE_WEBHOOK_SECRET", "whsec_test_stripe_secret")
TEST_CRM_SECRET = os.getenv("CRM_WEBHOOK_SECRET", "whsec_test_crm_secret")
TEST_DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://revops:revops_dev_password@localhost:5432/revops_etl",
)


@pytest.fixture
def test_settings() -> Settings:
    """Isolated runtime settings for fast deterministic tests."""
    return Settings(
        app_env="test",
        log_level="WARNING",
        database_url=TEST_DATABASE_URL,
        db_pool_min_size=1,
        db_pool_max_size=10,
        stripe_webhook_secret=TEST_STRIPE_SECRET,
        crm_webhook_secret=TEST_CRM_SECRET,
        signature_tolerance_seconds=300,
        retry_max_attempts=3,
        retry_base_delay_ms=10,
        allow_chaos_testing=True,
        alert_webhook_url="",
        alert_provider="slack",
        alert_dry_run=True,
        high_value_failure_threshold_usd=500.0,
    )


@pytest.fixture
async def app_and_client(
    test_settings: Settings,
) -> AsyncIterator[tuple[Any, httpx.AsyncClient]]:
    """Spin up FastAPI app with clean truncated PostgreSQL tables per test."""
    app = create_app(test_settings)
    async with app.router.lifespan_context(app):
        async with app.state.db.pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    TRUNCATE TABLE
                        raw_events,
                        dead_letter_events,
                        staging.stg_subscriptions,
                        staging.stg_invoices,
                        staging.stg_crm_deals
                    RESTART IDENTITY
                    """
                )
            await conn.commit()

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield app, client


def build_signed_stripe_request(
    payload: dict[str, Any],
    *,
    secret: str = TEST_STRIPE_SECRET,
    timestamp: int | None = None,
) -> tuple[bytes, dict[str, str]]:
    """Serialize payload and return (raw_bytes, headers) with valid Stripe HMAC-SHA256 signature."""
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    sig = compute_stripe_signature(raw, secret, timestamp=timestamp)
    return raw, {"Content-Type": "application/json", "Stripe-Signature": sig}


def build_signed_crm_request(
    payload: dict[str, Any],
    *,
    secret: str = TEST_CRM_SECRET,
) -> tuple[bytes, dict[str, str]]:
    """Serialize payload and return (raw_bytes, headers) with valid CRM HMAC-SHA256 signature."""
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    sig = compute_crm_signature(raw, secret)
    return raw, {"Content-Type": "application/json", "X-CRM-Signature": sig}
