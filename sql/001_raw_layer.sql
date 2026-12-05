-- =============================================================================
-- Layer 1: Raw Ingestion & Dead-Letter Queue (Immutable Event Log)
-- =============================================================================

CREATE TABLE IF NOT EXISTS raw_events (
    id              BIGSERIAL PRIMARY KEY,
    event_id        TEXT NOT NULL UNIQUE,
    source          TEXT NOT NULL CHECK (source IN ('stripe', 'crm')),
    event_type      TEXT NOT NULL,
    event_created_at TIMESTAMPTZ NOT NULL,
    payload         JSONB NOT NULL,
    signature_valid BOOLEAN NOT NULL DEFAULT TRUE,
    status          TEXT NOT NULL DEFAULT 'received'
                    CHECK (status IN ('received', 'processed', 'failed', 'replayed')),
    retry_count     INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    error_message   TEXT,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_raw_events_source_type
    ON raw_events (source, event_type);

CREATE INDEX IF NOT EXISTS idx_raw_events_status
    ON raw_events (status);

CREATE INDEX IF NOT EXISTS idx_raw_events_received_at
    ON raw_events (received_at DESC);


CREATE TABLE IF NOT EXISTS dead_letter_events (
    id                BIGSERIAL PRIMARY KEY,
    event_id          TEXT NOT NULL UNIQUE,
    source            TEXT NOT NULL CHECK (source IN ('stripe', 'crm')),
    event_type        TEXT,
    raw_payload       JSONB NOT NULL,
    headers           JSONB NOT NULL DEFAULT '{}'::jsonb,
    failure_reason    TEXT NOT NULL,
    failure_category  TEXT NOT NULL
                      CHECK (failure_category IN (
                          'validation_error',
                          'transient_exhausted',
                          'transformation_error',
                          'unknown_event_type'
                      )),
    retry_count       INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    status            TEXT NOT NULL DEFAULT 'pending'
                      CHECK (status IN ('pending', 'replayed', 'discarded')),
    first_failed_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_failed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    replayed_at       TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_dlq_status
    ON dead_letter_events (status);

CREATE INDEX IF NOT EXISTS idx_dlq_source_status
    ON dead_letter_events (source, status);
