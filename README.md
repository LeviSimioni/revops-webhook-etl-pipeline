# RevOps Webhook Ingestion & 3-Layer PostgreSQL ETL Pipeline

[![CI](https://github.com/LeviSimioni/revops-webhook-etl-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/LeviSimioni/revops-webhook-etl-pipeline/actions/workflows/ci.yml)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-009688.svg)](https://fastapi.tiangolo.com/)
[![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-336791.svg)](https://www.postgresql.org/)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A production-ready webhook ingestion service and 3-layer PostgreSQL ETL pipeline built for B2B SaaS and e-commerce Revenue Operations (RevOps). It ingests signed Stripe billing and CRM deal webhooks with database-enforced idempotency, out-of-order state reconciliation, exponential backoff retries, Dead-Letter Queue (DLQ) replay, automated Slack/Discord alerting, and BI-ready SQL revenue marts.

---

## Business Problem & ROI

Growing SaaS and e-commerce teams lose both money and engineering hours to fragile webhook integrations:

- **Duplicate invoices & inflated MRR:** Stripe and CRM providers guarantee *at-least-once* delivery. Without database-enforced idempotency, retries double-count revenue and break executive dashboards.
- **Silent webhook drops:** Unhandled schema drift or transient database hiccups cause events to vanish with `500` responses, forcing finance teams into 10–15 hours/month of manual CSV reconciliation.
- **Out-of-order billing regressions:** Late-arriving `subscription.updated` webhooks overwrite newer `subscription.deleted` cancellations, resurrecting churned customers in MRR reports.
- **Delayed failed-payment recovery:** Enterprise invoices failing silently delay dunning outreach and increase involuntary churn.

**What this pipeline delivers:**
- **Zero duplicate revenue rows** via atomic PostgreSQL `ON CONFLICT (event_id) DO NOTHING` gates.
- **Zero silent event loss** via exponential backoff retries + durable `dead_letter_events` capture and one-click replay (`POST /webhooks/dlq/replay`).
- **Deterministic state convergence** via monotonic `last_event_at` guards on every staging upsert.
- **Real-time revenue observability** via SQL analytics marts (`MRR`, `ARR`, `Net Revenue`, `Churn Rate`, `Failed Payment Rate`, `CRM Pipeline`) and instant Slack/Discord alerts on high-value failed payments (≥ $500) or DLQ spikes.

---

## Architecture

```mermaid
flowchart LR
    subgraph Providers["Upstream Webhook Providers"]
        ST["Stripe Billing Events"]
        CRM["CRM Deal Events"]
    end

    subgraph API["FastAPI Ingestion Service (Python 3.12)"]
        HMAC["HMAC-SHA256 Verifier\n(401 on tampered/expired)"]
        IDEM["Atomic Idempotency Gate\n(ON CONFLICT event_id)"]
        RETRY["ETL Transform + Exponential Backoff"]
        ALERT["Slack / Discord Alerting\n(>$500 Failed Invoice & DLQ)"]
        REPLAY["DLQ Replay API\nPOST /webhooks/dlq/replay"]
        SUMMARY["Analytics API\nGET /analytics/summary"]
    end

    subgraph PG["PostgreSQL 16 (3-Layer Warehouse)"]
        RAW[("Layer 1: Raw & DLQ\nraw_events\ndead_letter_events")]
        STG[("Layer 2: Staging\nstg_subscriptions\nstg_invoices\nstg_crm_deals")]
        MART[("Layer 3: Analytics Marts\nmart_mrr_metrics\nmart_revenue_metrics\nmart_crm_pipeline\nmart_revops_summary")]
    end

    ST --> HMAC
    CRM --> HMAC
    HMAC --> IDEM
    IDEM --> RAW
    IDEM --> RETRY
    RETRY -->|Success| STG
    RETRY -->|Retries Exhausted / Schema Error| RAW
    RETRY -->|High-Value Failed Payment| ALERT
    RAW -->|DLQ Capture| ALERT
    REPLAY -->|Safe Reprocess| RAW
    REPLAY --> STG
    STG --> MART
    RAW --> MART
    MART --> SUMMARY
```

---

## Resilience Benchmark (10,000-Event Load & Chaos Test)

Measured by running [`scripts/simulate_events.py`](scripts/simulate_events.py) (`--total-events 10000 --concurrency 40 --seed 42`) against a live FastAPI + PostgreSQL stack with injected duplicates (15%), out-of-order timestamps (5%), tampered HMAC signatures (2%), transient faults (0.4%), and non-retryable / exhausted failures (0.6%):

| Metric | Measured Result | Engineering Guarantee Verified |
| :--- | ---: | :--- |
| **Total Events Sent** | **10,000** | Realistic SaaS billing + CRM workload |
| **Processed Successfully (Unique)** | **8,240** | 100% persisted across `raw_events` → `staging` → `analytics_marts` |
| **Duplicates Blocked (Idempotent)** | **1,500** | 100% of 1,500 duplicate deliveries rejected without double-counting |
| **Out-of-Order Events Reconciled** | **500** | Stale timestamps blocked from regressing newer staging state |
| **Invalid HMAC Signatures Rejected (`401`)** | **200** | 100% of tampered payloads rejected before touching PostgreSQL |
| **Transient Failures Auto-Recovered** | **40** | 100% recovered automatically via exponential backoff |
| **Failed Events Captured in DLQ** | **60** | 100% persisted in `dead_letter_events` (verified in DB) |
| **Unexpected / Silently Dropped Events** | **0** | **0.00% data loss** (`8,240 + 1,500 + 200 + 60 = 10,000`) |
| **Total Wall-Clock Duration** | **77.83 s** | Single Uvicorn worker, full ACID transactions |
| **Sustained Throughput** | **128.5 events/sec** | Async `psycopg3` connection pool (`concurrency=40`) |
| **Latency (p50 / p95 / p99)** | **205.04 / 886.99 / 1,342.02 ms** | End-to-end HTTP + HMAC + PostgreSQL commit |

**Final Live Mart Snapshot (`GET /analytics/summary` after 10,000 events):**

| RevOps Metric | Value |
| :--- | ---: |
| **Active Subscriptions / Total** | `605` / `654` |
| **Monthly Recurring Revenue (MRR)** | **$177,540.00** |
| **Annual Recurring Revenue (ARR)** | **$2,130,480.00** |
| **Net Revenue (Paid − Refunds)** | **$1,420,538.00** |
| **Subscription Churn Rate** | **7.49%** |
| **Failed Payment Rate** | **5.14%** ($87,503.00 failed) |
| **CRM Closed-Won Revenue** | **$4,459,200.00** (`62.57%` win rate) |
| **Pending DLQ Count** | **60** (ready for `POST /webhooks/dlq/replay`) |

---

## 3-Layer PostgreSQL Data Model

SQL migrations run automatically and idempotently at API startup from [`sql/`](sql/):

1. **Layer 1 — Raw & DLQ ([`sql/001_raw_layer.sql`](sql/001_raw_layer.sql))**
   - `raw_events`: Immutable raw JSONB payload log with `UNIQUE (event_id)`, processing status (`received`, `processed`, `failed`, `replayed`), retry counts, and error trace.
   - `dead_letter_events`: Durable Dead-Letter Queue with failure category (`validation_error`, `transient_exhausted`, `transformation_error`, `unknown_event_type`), sanitized request headers, and replay timestamps.
2. **Layer 2 — Staging ([`sql/002_staging_layer.sql`](sql/002_staging_layer.sql))**
   - `staging.stg_subscriptions`: Normalized monthly USD equivalent (`year / 12`), status, and monotonic `WHERE EXCLUDED.last_event_at >= staging.stg_subscriptions.last_event_at` upsert guard.
   - `staging.stg_invoices`: Typed USD amounts (`amount_due_usd`, `amount_paid_usd`, `refund_amount_usd`), failure codes, and refund-safe out-of-order reconciliation.
   - `staging.stg_crm_deals`: Normalized deal pipeline stages, owner attribution, and close timestamps.
3. **Layer 3 — Analytics Marts ([`sql/003_analytics_marts.sql`](sql/003_analytics_marts.sql))**
   - BI-ready SQL views: `mart_mrr_metrics`, `mart_revenue_metrics`, `mart_crm_pipeline`, `mart_pipeline_health`, and the unified `mart_revops_summary` consumed by `GET /analytics/summary` (and directly queryable by Metabase, Looker, or Power BI).

---

## Quickstart (One-Command Docker Compose)

```bash
git clone https://github.com/LeviSimioni/revops-webhook-etl-pipeline.git
cd revops-webhook-etl-pipeline
cp .env.example .env
docker compose up --build
```

Once healthy:
- **Interactive OpenAPI Docs:** `http://localhost:8000/docs`
- **Healthcheck:** `http://localhost:8000/health`
- **Live RevOps Analytics Summary:** `http://localhost:8000/analytics/summary`

### Run the 10,000-Event Load & Chaos Simulator

In a second terminal while Docker Compose is running:

```bash
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows:     .\.venv\Scripts\activate
pip install -e ".[dev]"

python scripts/simulate_events.py --total-events 10000 --concurrency 40
```

---

## API Reference

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Liveness and PostgreSQL connectivity readiness probe |
| `POST` | `/webhooks/stripe` | Ingest Stripe events (`Stripe-Signature: t=<ts>,v1=<hmac>`). Returns `200` (`processed`/`duplicate`), `202` (`dead_lettered`), or `401` (invalid HMAC) |
| `POST` | `/webhooks/crm` | Ingest CRM deal events (`X-CRM-Signature: sha256=<hmac>`). Returns `200`, `202`, or `401` |
| `GET` | `/webhooks/dlq` | Inspect pending or replayed Dead-Letter Queue events (`?status=pending&limit=50`) |
| `POST` | `/webhooks/dlq/replay` | Safely reprocess pending DLQ events (supports filtering by `event_ids`/`source` and `payload_overrides` for schema fixes) |
| `GET` | `/analytics/summary` | Executive RevOps JSON summary queried directly from `analytics_marts.mart_revops_summary` |

### Automated Slack / Discord Alerting

Alerts fire automatically for:
1. Any `invoice.payment_failed` event where `amount_due_usd >= HIGH_VALUE_FAILURE_THRESHOLD_USD` (default **$500.00**).
2. Any webhook routed to `dead_letter_events`.

Set `ALERT_WEBHOOK_URL` and `ALERT_DRY_RUN=false` (with `ALERT_PROVIDER=slack` or `discord`) for live delivery. When no URL is configured, the service runs in `dry-run` mode and emits the exact formatted Block Kit / Discord Embed payload as structured JSON logs.

---

## Local Testing & Code Quality

```bash
# Lint & format verification
ruff check .
ruff format --check .

# Run full PostgreSQL integration test suite (HMAC, idempotency, concurrency, DLQ replay, marts, alerts)
pytest -v
```

GitHub Actions (`.github/workflows/ci.yml`) automatically runs `ruff check`, `ruff format --check`, and the full `pytest` suite against a live `postgres:16-alpine` service container on every push and Pull Request.

---

## Project Structure

```text
revops-webhook-etl-pipeline/
├── .github/workflows/ci.yml      # Automated Ruff + Pytest CI with PostgreSQL 16
├── app/
│   ├── alerts.py                 # Slack/Discord webhook notifier + dry-run mode
│   ├── config.py                 # Environment-backed Pydantic Settings
│   ├── db.py                     # Async psycopg3 pool & idempotent SQL migration runner
│   ├── etl.py                    # Idempotent ingestion, backoff retries, staging upserts, DLQ replay
│   ├── logging_config.py         # Structured JSON logging formatter
│   ├── main.py                   # FastAPI app, middleware, webhook & analytics routes
│   ├── models.py                 # Pydantic request/response contracts
│   └── security.py               # Constant-time HMAC-SHA256 verification (Stripe & CRM)
├── scripts/
│   └── simulate_events.py        # 10,000-event load & chaos simulator with benchmark table
├── sql/
│   ├── 001_raw_layer.sql         # raw_events + dead_letter_events
│   ├── 002_staging_layer.sql     # staging.stg_subscriptions, stg_invoices, stg_crm_deals
│   └── 003_analytics_marts.sql   # BI-ready analytics_marts views
├── tests/                        # 13 PostgreSQL integration tests
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml
└── .env.example
```

## License

MIT License — see [LICENSE](LICENSE).
