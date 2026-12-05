-- =============================================================================
-- Layer 2: Staging (Typed, Normalized, Out-of-Order Safe Entities)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.stg_subscriptions (
    subscription_id     TEXT PRIMARY KEY,
    customer_id         TEXT NOT NULL,
    plan_id             TEXT NOT NULL,
    plan_interval       TEXT NOT NULL CHECK (plan_interval IN ('month', 'year')),
    amount_cents        BIGINT NOT NULL CHECK (amount_cents >= 0),
    monthly_amount_usd  NUMERIC(12, 2) NOT NULL CHECK (monthly_amount_usd >= 0),
    currency            TEXT NOT NULL DEFAULT 'usd',
    status              TEXT NOT NULL
                        CHECK (status IN ('active', 'past_due', 'canceled', 'trialing')),
    started_at          TIMESTAMPTZ,
    canceled_at         TIMESTAMPTZ,
    last_event_id       TEXT NOT NULL,
    last_event_at       TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_stg_subscriptions_customer
    ON staging.stg_subscriptions (customer_id);

CREATE INDEX IF NOT EXISTS idx_stg_subscriptions_status
    ON staging.stg_subscriptions (status);


CREATE TABLE IF NOT EXISTS staging.stg_invoices (
    invoice_id          TEXT PRIMARY KEY,
    subscription_id     TEXT,
    customer_id         TEXT NOT NULL,
    amount_due_usd      NUMERIC(12, 2) NOT NULL CHECK (amount_due_usd >= 0),
    amount_paid_usd     NUMERIC(12, 2) NOT NULL DEFAULT 0 CHECK (amount_paid_usd >= 0),
    refund_amount_usd   NUMERIC(12, 2) NOT NULL DEFAULT 0 CHECK (refund_amount_usd >= 0),
    currency            TEXT NOT NULL DEFAULT 'usd',
    status              TEXT NOT NULL
                        CHECK (status IN ('open', 'paid', 'payment_failed', 'void', 'refunded')),
    failure_code        TEXT,
    invoice_created_at  TIMESTAMPTZ NOT NULL,
    paid_at             TIMESTAMPTZ,
    last_event_id       TEXT NOT NULL,
    last_event_at       TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_stg_invoices_customer
    ON staging.stg_invoices (customer_id);

CREATE INDEX IF NOT EXISTS idx_stg_invoices_status
    ON staging.stg_invoices (status);


CREATE TABLE IF NOT EXISTS staging.stg_crm_deals (
    deal_id             TEXT PRIMARY KEY,
    account_id          TEXT NOT NULL,
    customer_id         TEXT,
    deal_name           TEXT NOT NULL,
    stage               TEXT NOT NULL
                        CHECK (stage IN (
                            'qualification',
                            'proposal',
                            'negotiation',
                            'closed_won',
                            'closed_lost'
                        )),
    amount_usd          NUMERIC(12, 2) NOT NULL CHECK (amount_usd >= 0),
    owner_email         TEXT,
    closed_at           TIMESTAMPTZ,
    last_event_id       TEXT NOT NULL,
    last_event_at       TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_stg_crm_deals_stage
    ON staging.stg_crm_deals (stage);

CREATE INDEX IF NOT EXISTS idx_stg_crm_deals_customer
    ON staging.stg_crm_deals (customer_id);
