"""FastAPI entrypoint for the RevOps Webhook Ingestion & 3-Layer PostgreSQL ETL Pipeline."""

from __future__ import annotations

import asyncio
import logging
import sys
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response, status

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from app.alerts import AlertDispatcher
from app.config import Settings, get_settings
from app.db import Database
from app.etl import WebhookETLService
from app.logging_config import configure_logging
from app.models import (
    DLQEventRecord,
    DLQReplayRequest,
    DLQReplayResponse,
    RevenueAnalyticsSummary,
    WebhookResponse,
)
from app.security import (
    SignatureVerificationError,
    verify_crm_signature,
    verify_stripe_signature,
)

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Application factory enabling clean dependency isolation in tests and production."""
    runtime_settings = settings or get_settings()
    configure_logging(runtime_settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        db = Database(runtime_settings)
        alerts = AlertDispatcher(runtime_settings)
        await db.open()

        app.state.settings = runtime_settings
        app.state.db = db
        app.state.alerts = alerts
        app.state.etl = WebhookETLService(db=db, settings=runtime_settings, alerts=alerts)

        logger.info("service_started", extra={"env": runtime_settings.app_env})
        try:
            yield
        finally:
            await alerts.close()
            await db.close()
            logger.info("service_stopped")

    app = FastAPI(
        title="RevOps Webhook Ingestion & 3-Layer PostgreSQL ETL",
        description=(
            "Production-grade Stripe and CRM webhook receiver featuring HMAC-SHA256 verification, "
            "database-enforced idempotency, exponential backoff retries, Dead-Letter Queue replay, "
            "Slack/Discord alerting, and a 3-layer PostgreSQL analytics mart "
            "(raw -> staging -> marts)."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def structured_request_logging(request: Request, call_next: Any) -> Response:
        request_id = request.headers.get("x-request-id") or uuid.uuid4().hex[:12]
        start = time.perf_counter()
        response: Response = await call_next(request)
        duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
        response.headers["X-Request-ID"] = request_id
        logger.info(
            "http_request",
            extra={
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
                "latency_ms": duration_ms,
            },
        )
        return response

    def get_etl(request: Request) -> WebhookETLService:
        return request.app.state.etl

    def get_app_settings(request: Request) -> Settings:
        return request.app.state.settings

    @app.get("/health", tags=["Operations"])
    async def healthcheck(request: Request) -> dict[str, Any]:
        """Liveness and PostgreSQL readiness probe."""
        db: Database = request.app.state.db
        ok = await db.healthcheck()
        if not ok:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Database connectivity check failed",
            )
        return {"status": "healthy", "database": "connected"}

    @app.post(
        "/webhooks/stripe",
        response_model=WebhookResponse,
        tags=["Webhooks"],
        summary="Ingest a signed Stripe webhook event",
    )
    async def ingest_stripe_webhook(
        request: Request,
        response: Response,
        stripe_signature: str | None = Header(default=None, alias="Stripe-Signature"),
        x_stripe_signature: str | None = Header(default=None, alias="X-Stripe-Signature"),
        etl: WebhookETLService = Depends(get_etl),
        cfg: Settings = Depends(get_app_settings),
    ) -> WebhookResponse:
        raw_body = await request.body()
        sig_header = stripe_signature or x_stripe_signature

        try:
            verify_stripe_signature(
                payload=raw_body,
                signature_header=sig_header,
                secret=cfg.stripe_webhook_secret,
                tolerance_seconds=cfg.signature_tolerance_seconds,
            )
        except SignatureVerificationError as exc:
            logger.warning(
                "webhook_signature_rejected",
                extra={"source": "stripe", "reason": str(exc)},
            )
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail=f"Invalid webhook signature: {exc}",
            ) from exc

        result = await etl.ingest_webhook(
            source="stripe",
            raw_body=raw_body,
            headers=dict(request.headers),
        )
        if result.status == "dead_lettered":
            response.status_code = status.HTTP_202_ACCEPTED
        return result

    @app.post(
        "/webhooks/crm",
        response_model=WebhookResponse,
        tags=["Webhooks"],
        summary="Ingest a signed CRM deal webhook event",
    )
    async def ingest_crm_webhook(
        request: Request,
        response: Response,
        x_crm_signature: str | None = Header(default=None, alias="X-CRM-Signature"),
        etl: WebhookETLService = Depends(get_etl),
        cfg: Settings = Depends(get_app_settings),
    ) -> WebhookResponse:
        raw_body = await request.body()

        try:
            verify_crm_signature(
                payload=raw_body,
                signature_header=x_crm_signature,
                secret=cfg.crm_webhook_secret,
            )
        except SignatureVerificationError as exc:
            logger.warning(
                "webhook_signature_rejected",
                extra={"source": "crm", "reason": str(exc)},
            )
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail=f"Invalid webhook signature: {exc}",
            ) from exc

        result = await etl.ingest_webhook(
            source="crm",
            raw_body=raw_body,
            headers=dict(request.headers),
        )
        if result.status == "dead_lettered":
            response.status_code = status.HTTP_202_ACCEPTED
        return result

    @app.get(
        "/webhooks/dlq",
        response_model=list[DLQEventRecord],
        tags=["Dead-Letter Queue"],
        summary="Inspect captured Dead-Letter Queue events",
    )
    async def list_dlq_events(
        dlq_status: str | None = Query(default="pending", alias="status"),
        limit: int = Query(default=50, ge=1, le=500),
        etl: WebhookETLService = Depends(get_etl),
    ) -> list[DLQEventRecord]:
        return await etl.list_dlq_events(status=dlq_status, limit=limit)

    @app.post(
        "/webhooks/dlq/replay",
        response_model=DLQReplayResponse,
        tags=["Dead-Letter Queue"],
        summary="Safely replay pending Dead-Letter Queue events",
    )
    async def replay_dlq_events(
        payload: DLQReplayRequest | None = None,
        etl: WebhookETLService = Depends(get_etl),
    ) -> DLQReplayResponse:
        replay_req = payload or DLQReplayRequest()
        return await etl.replay_dlq(replay_req)

    @app.get(
        "/analytics/summary",
        response_model=RevenueAnalyticsSummary,
        tags=["Analytics Marts"],
        summary="Return real-time RevOps metrics from PostgreSQL analytics marts",
    )
    async def analytics_summary(
        etl: WebhookETLService = Depends(get_etl),
    ) -> RevenueAnalyticsSummary:
        return await etl.get_analytics_summary()

    return app


app = create_app()
