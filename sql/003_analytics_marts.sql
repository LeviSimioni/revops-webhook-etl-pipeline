-- =============================================================================
-- Layer 3: Analytics Marts (BI-Ready RevOps Views)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS analytics_marts;

CREATE OR REPLACE VIEW analytics_marts.mart_mrr_metrics AS
SELECT
    COUNT(*) FILTER (WHERE status = 'active')::BIGINT          AS active_subscriptions,
    COUNT(*) FILTER (WHERE status = 'canceled')::BIGINT        AS canceled_subscriptions,
    COUNT(*) FILTER (WHERE status = 'past_due')::BIGINT        AS past_due_subscriptions,
    COUNT(*)::BIGINT                                           AS total_subscriptions,
    COALESCE(
        ROUND(SUM(monthly_amount_usd) FILTER (WHERE status = 'active'), 2),
        0.00
    )::NUMERIC(14, 2)                                          AS mrr_usd,
    COALESCE(
        ROUND(SUM(monthly_amount_usd) FILTER (WHERE status = 'active') * 12, 2),
        0.00
    )::NUMERIC(14, 2)                                          AS arr_usd,
    COALESCE(
        ROUND(
            100.0 * COUNT(*) FILTER (WHERE status = 'canceled')
            / NULLIF(COUNT(*), 0),
            2
        ),
        0.00
    )::NUMERIC(6, 2)                                           AS churn_rate_pct
FROM staging.stg_subscriptions;


CREATE OR REPLACE VIEW analytics_marts.mart_revenue_metrics AS
SELECT
    COUNT(*)::BIGINT                                           AS total_invoices,
    COUNT(*) FILTER (WHERE status IN ('paid', 'refunded'))::BIGINT AS paid_invoices,
    COUNT(*) FILTER (WHERE status = 'payment_failed')::BIGINT  AS failed_invoices,
    COALESCE(ROUND(SUM(amount_paid_usd), 2), 0.00)::NUMERIC(14, 2)
                                                               AS gross_revenue_usd,
    COALESCE(ROUND(SUM(refund_amount_usd), 2), 0.00)::NUMERIC(14, 2)
                                                               AS total_refunds_usd,
    COALESCE(
        ROUND(SUM(GREATEST(amount_paid_usd - refund_amount_usd, 0)), 2),
        0.00
    )::NUMERIC(14, 2)                                          AS net_revenue_usd,
    COALESCE(
        ROUND(SUM(amount_due_usd) FILTER (WHERE status = 'payment_failed'), 2),
        0.00
    )::NUMERIC(14, 2)                                          AS failed_payment_amount_usd,
    COALESCE(
        ROUND(
            100.0 * COUNT(*) FILTER (WHERE status = 'payment_failed')
            / NULLIF(
                COUNT(*) FILTER (WHERE status IN ('paid', 'refunded', 'payment_failed')),
                0
            ),
            2
        ),
        0.00
    )::NUMERIC(6, 2)                                           AS failed_payment_rate_pct
FROM staging.stg_invoices;


CREATE OR REPLACE VIEW analytics_marts.mart_crm_pipeline AS
SELECT
    COUNT(*)::BIGINT                                           AS total_deals,
    COUNT(*) FILTER (WHERE stage = 'closed_won')::BIGINT       AS closed_won_deals,
    COUNT(*) FILTER (WHERE stage = 'closed_lost')::BIGINT      AS closed_lost_deals,
    COALESCE(
        ROUND(
            SUM(amount_usd) FILTER (WHERE stage NOT IN ('closed_won', 'closed_lost')),
            2
        ),
        0.00
    )::NUMERIC(14, 2)                                          AS open_pipeline_usd,
    COALESCE(
        ROUND(SUM(amount_usd) FILTER (WHERE stage = 'closed_won'), 2),
        0.00
    )::NUMERIC(14, 2)                                          AS closed_won_usd,
    COALESCE(
        ROUND(
            100.0 * COUNT(*) FILTER (WHERE stage = 'closed_won')
            / NULLIF(
                COUNT(*) FILTER (WHERE stage IN ('closed_won', 'closed_lost')),
                0
            ),
            2
        ),
        0.00
    )::NUMERIC(6, 2)                                           AS win_rate_pct
FROM staging.stg_crm_deals;


CREATE OR REPLACE VIEW analytics_marts.mart_pipeline_health AS
WITH raw_stats AS (
    SELECT
        COUNT(*)::BIGINT                                       AS total_raw_events,
        COUNT(*) FILTER (WHERE status = 'processed')::BIGINT   AS processed_events,
        COUNT(*) FILTER (WHERE status = 'failed')::BIGINT      AS failed_events,
        COUNT(*) FILTER (WHERE status = 'replayed')::BIGINT    AS replayed_events
    FROM raw_events
),
dlq_stats AS (
    SELECT
        COUNT(*) FILTER (WHERE status = 'pending')::BIGINT     AS dlq_pending_count,
        COUNT(*) FILTER (WHERE status = 'replayed')::BIGINT    AS dlq_replayed_count,
        COUNT(*)::BIGINT                                       AS dlq_total_count
    FROM dead_letter_events
)
SELECT
    raw_stats.total_raw_events,
    raw_stats.processed_events,
    raw_stats.failed_events,
    raw_stats.replayed_events,
    dlq_stats.dlq_pending_count,
    dlq_stats.dlq_replayed_count,
    dlq_stats.dlq_total_count
FROM raw_stats
CROSS JOIN dlq_stats;


CREATE OR REPLACE VIEW analytics_marts.mart_revops_summary AS
SELECT
    mrr.active_subscriptions,
    mrr.canceled_subscriptions,
    mrr.past_due_subscriptions,
    mrr.total_subscriptions,
    mrr.mrr_usd,
    mrr.arr_usd,
    mrr.churn_rate_pct,
    rev.total_invoices,
    rev.paid_invoices,
    rev.failed_invoices,
    rev.gross_revenue_usd,
    rev.total_refunds_usd,
    rev.net_revenue_usd,
    rev.failed_payment_amount_usd,
    rev.failed_payment_rate_pct,
    crm.total_deals,
    crm.closed_won_deals,
    crm.closed_lost_deals,
    crm.open_pipeline_usd,
    crm.closed_won_usd,
    crm.win_rate_pct,
    health.total_raw_events,
    health.processed_events,
    health.failed_events,
    health.replayed_events,
    health.dlq_pending_count,
    health.dlq_replayed_count,
    health.dlq_total_count
FROM analytics_marts.mart_mrr_metrics AS mrr
CROSS JOIN analytics_marts.mart_revenue_metrics AS rev
CROSS JOIN analytics_marts.mart_crm_pipeline AS crm
CROSS JOIN analytics_marts.mart_pipeline_health AS health;
