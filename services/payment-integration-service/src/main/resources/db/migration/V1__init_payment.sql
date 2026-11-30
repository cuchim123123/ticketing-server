-- Payment Integration bounded context schema (payment_db)
-- Exclusive to services/payment-integration-service/.
-- Reconciled with ADR-001 (Payment Provider Independence), LLD-004, LLD-005, INV-008/012/013/016.
-- Zero provider-specific assumptions or hardcoded provider enums.

CREATE TABLE payment_sessions (
    id                      UUID PRIMARY KEY,
    booking_id              UUID NOT NULL UNIQUE,
    performance_id          UUID NOT NULL,
    customer_id             UUID NOT NULL,
    amount_minor_units      BIGINT NOT NULL CHECK (amount_minor_units > 0),
    currency                VARCHAR(3) NOT NULL,
    initiation_gate_status  VARCHAR(16) NOT NULL CHECK (initiation_gate_status IN ('OPEN', 'CLOSED')),
    collection_status       VARCHAR(24) NOT NULL CHECK (collection_status IN ('NOT_COLLECTED', 'UNRESOLVED', 'COLLECTED')),
    active_provider_code    VARCHAR(32),
    collected_provider_code VARCHAR(32),
    version                 BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at              TIMESTAMPTZ NOT NULL,
    updated_at              TIMESTAMPTZ NOT NULL
);

CREATE TABLE payment_attempts (
    id                           UUID PRIMARY KEY,
    payment_session_id           UUID NOT NULL REFERENCES payment_sessions (id) ON DELETE RESTRICT,
    provider_code                VARCHAR(32) NOT NULL,
    attempt_number               INT NOT NULL CHECK (attempt_number >= 1),
    idempotency_key              VARCHAR(128) NOT NULL UNIQUE,
    provider_reference           VARCHAR(256),
    status                       VARCHAR(32) NOT NULL CHECK (
        status IN (
            'REGISTERED',
            'DISPATCHING',
            'PENDING',
            'UNKNOWN',
            'CONFIRMED_COLLECTED',
            'DEFINITIVELY_FAILED',
            'DEFINITIVELY_CANCELLED',
            'EXPIRED_UNCOLLECTIBLE'
        )
    ),
    definitively_non_collectible BOOLEAN NOT NULL DEFAULT FALSE,
    failure_reason               VARCHAR(256),
    version                      BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at                   TIMESTAMPTZ NOT NULL,
    updated_at                   TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_payment_attempts_seq UNIQUE (payment_session_id, attempt_number)
);

-- INV-013: At most ONE unresolved attempt per payment session across all states including REGISTERED/DISPATCHING/PENDING/UNKNOWN.
CREATE UNIQUE INDEX uq_payment_attempts_one_unresolved
    ON payment_attempts (payment_session_id)
    WHERE status IN ('REGISTERED', 'DISPATCHING', 'PENDING', 'UNKNOWN');

CREATE TABLE payment_evidence (
    id                 UUID PRIMARY KEY,
    payment_session_id UUID NOT NULL REFERENCES payment_sessions (id) ON DELETE RESTRICT,
    attempt_id         UUID REFERENCES payment_attempts (id) ON DELETE RESTRICT,
    provider_code      VARCHAR(32) NOT NULL,
    source             VARCHAR(32) NOT NULL CHECK (source IN ('INITIATION', 'WEBHOOK', 'STATUS_QUERY', 'RECONCILIATION')),
    provider_event_id  VARCHAR(160),
    observed_outcome   VARCHAR(48) NOT NULL,
    payload_json       TEXT NOT NULL,
    recorded_at        TIMESTAMPTZ NOT NULL
);

CREATE TABLE refund_operations (
    id                        UUID PRIMARY KEY,
    payment_session_id        UUID NOT NULL REFERENCES payment_sessions (id) ON DELETE RESTRICT,
    provider_code             VARCHAR(32) NOT NULL,
    refund_amount_minor_units BIGINT NOT NULL CHECK (refund_amount_minor_units > 0),
    currency                  VARCHAR(3) NOT NULL,
    reason                    VARCHAR(128) NOT NULL,
    status                    VARCHAR(24) NOT NULL CHECK (
        status IN ('REQUESTED', 'DISPATCHING', 'PENDING', 'CONFIRMED', 'FAILED', 'MANUAL_REQUIRED')
    ),
    provider_refund_reference VARCHAR(256),
    idempotency_key           VARCHAR(128) NOT NULL UNIQUE,
    version                   BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at                TIMESTAMPTZ NOT NULL,
    updated_at                TIMESTAMPTZ NOT NULL
);

CREATE TABLE provider_webhook_inbox (
    id                 UUID PRIMARY KEY,
    provider_code      VARCHAR(32) NOT NULL,
    provider_event_id  VARCHAR(160) NOT NULL,
    signature_verified BOOLEAN NOT NULL,
    payload_json       TEXT NOT NULL,
    received_at        TIMESTAMPTZ NOT NULL,
    processed_at       TIMESTAMPTZ,
    CONSTRAINT uq_provider_webhook_event UNIQUE (provider_code, provider_event_id)
);

CREATE TABLE payment_closure_tombstones (
    booking_id    UUID PRIMARY KEY,
    closed_reason VARCHAR(128) NOT NULL,
    closed_at     TIMESTAMPTZ NOT NULL
);

CREATE TABLE performance_payment_gates (
    performance_id UUID PRIMARY KEY,
    gate_status    VARCHAR(16) NOT NULL CHECK (gate_status IN ('OPEN', 'CLOSED')),
    updated_at     TIMESTAMPTZ NOT NULL
);

CREATE TABLE release_authorizations (
    id                 UUID PRIMARY KEY,
    booking_id         UUID NOT NULL UNIQUE,
    payment_session_id UUID REFERENCES payment_sessions (id) ON DELETE RESTRICT,
    reason             VARCHAR(128) NOT NULL,
    authorized_at      TIMESTAMPTZ NOT NULL
);

CREATE TABLE payment_quarantine (
    id                 UUID PRIMARY KEY,
    payment_session_id UUID NOT NULL REFERENCES payment_sessions (id) ON DELETE RESTRICT,
    booking_id         UUID NOT NULL,
    provider_code      VARCHAR(32) NOT NULL,
    reason             VARCHAR(160) NOT NULL,
    status             VARCHAR(24) NOT NULL CHECK (status IN ('OPEN', 'RESOLVED')),
    created_at         TIMESTAMPTZ NOT NULL,
    resolved_at        TIMESTAMPTZ
);

CREATE TABLE outbox_events (
    id             UUID PRIMARY KEY,
    aggregate_type VARCHAR(64) NOT NULL,
    aggregate_id   UUID NOT NULL,
    event_type     VARCHAR(96) NOT NULL,
    payload_json   TEXT NOT NULL,
    occurred_at    TIMESTAMPTZ NOT NULL,
    published_at   TIMESTAMPTZ
);

CREATE INDEX idx_payment_outbox_unpublished ON outbox_events (occurred_at) WHERE published_at IS NULL;
