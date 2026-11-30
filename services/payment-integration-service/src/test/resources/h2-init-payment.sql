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
    created_at              TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at              TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE payment_attempts (
    id                           UUID PRIMARY KEY,
    payment_session_id           UUID NOT NULL REFERENCES payment_sessions (id) ON DELETE RESTRICT,
    provider_code                VARCHAR(32) NOT NULL,
    attempt_number               INT NOT NULL CHECK (attempt_number >= 1),
    idempotency_key              VARCHAR(128) NOT NULL UNIQUE,
    provider_reference           VARCHAR(256),
    status                       VARCHAR(32) NOT NULL,
    definitively_non_collectible BOOLEAN NOT NULL DEFAULT FALSE,
    failure_reason               VARCHAR(256),
    version                      BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at                   TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at                   TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uq_payment_attempts_seq UNIQUE (payment_session_id, attempt_number)
);

CREATE TABLE provider_webhook_inbox (
    id                 UUID PRIMARY KEY,
    provider_code      VARCHAR(32) NOT NULL,
    provider_event_id  VARCHAR(160) NOT NULL,
    signature_verified BOOLEAN NOT NULL,
    payload_json       TEXT NOT NULL,
    received_at        TIMESTAMP WITH TIME ZONE NOT NULL,
    processed_at       TIMESTAMP WITH TIME ZONE,
    CONSTRAINT uq_provider_webhook_event UNIQUE (provider_code, provider_event_id)
);

CREATE TABLE payment_closure_tombstones (
    booking_id    UUID PRIMARY KEY,
    closed_reason VARCHAR(128) NOT NULL,
    closed_at     TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE payment_quarantine (
    id                 UUID PRIMARY KEY,
    payment_session_id UUID NOT NULL REFERENCES payment_sessions (id) ON DELETE RESTRICT,
    booking_id         UUID NOT NULL,
    provider_code      VARCHAR(32) NOT NULL,
    reason             VARCHAR(160) NOT NULL,
    status             VARCHAR(24) NOT NULL,
    created_at         TIMESTAMP WITH TIME ZONE NOT NULL,
    resolved_at        TIMESTAMP WITH TIME ZONE
);
