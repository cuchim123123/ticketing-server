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
    checkout_deadline       TIMESTAMP WITH TIME ZONE,
    version                 BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at              TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at              TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE payment_attempts (
    id                           UUID PRIMARY KEY,
    payment_session_id           UUID NOT NULL REFERENCES payment_sessions (id) ON DELETE RESTRICT,
    provider_code                VARCHAR(32) NOT NULL,
    provider_account_id          VARCHAR(128),
    attempt_number               INT NOT NULL CHECK (attempt_number >= 1),
    idempotency_key              VARCHAR(128) NOT NULL UNIQUE,
    confirm_idempotency_key      VARCHAR(128),
    confirmation_registered_at   TIMESTAMP WITH TIME ZONE,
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

CREATE TABLE outbox_events (
    id                     UUID PRIMARY KEY,
    aggregate_type         VARCHAR(64) NOT NULL,
    aggregate_id           UUID NOT NULL,
    aggregate_version      BIGINT NOT NULL DEFAULT 0,
    event_type             VARCHAR(96) NOT NULL,
    schema_version         INT NOT NULL DEFAULT 1,
    destination_type       VARCHAR(16) NOT NULL DEFAULT 'KAFKA'
        CHECK (destination_type IN ('KAFKA', 'SQS')),
    topic_or_queue         VARCHAR(160) NOT NULL DEFAULT 'payment.events',
    partition_or_group_key VARCHAR(160) NOT NULL DEFAULT '',
    operation_id           UUID,
    correlation_id         UUID,
    payload_json           TEXT NOT NULL,
    occurred_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    status                 VARCHAR(32) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    attempt_count          INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at        TIMESTAMP WITH TIME ZONE NOT NULL,
    published_at           TIMESTAMP WITH TIME ZONE
);

CREATE TABLE inbox_events (
    message_id   UUID PRIMARY KEY,
    producer     VARCHAR(64) NOT NULL,
    operation_id UUID NOT NULL,
    message_type VARCHAR(128) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE refund_operations (
    id                        UUID PRIMARY KEY,
    payment_session_id        UUID NOT NULL REFERENCES payment_sessions (id) ON DELETE RESTRICT,
    booking_id                UUID NOT NULL,
    provider_code             VARCHAR(32) NOT NULL,
    amount_minor_units        BIGINT NOT NULL CHECK (amount_minor_units > 0),
    currency                  VARCHAR(3) NOT NULL,
    idempotency_key           VARCHAR(128) NOT NULL UNIQUE,
    provider_refund_reference VARCHAR(256),
    status                    VARCHAR(24) NOT NULL CHECK (status IN ('REQUESTED', 'PENDING', 'CONFIRMED', 'FAILED')),
    reason                    VARCHAR(256) NOT NULL,
    created_at                TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at                TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE release_authorizations (
    id                 UUID PRIMARY KEY,
    booking_id         UUID NOT NULL UNIQUE,
    payment_session_id UUID,
    reason             VARCHAR(160) NOT NULL,
    authorized_at      TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE performance_payment_gates (
    performance_id UUID PRIMARY KEY,
    gate_status    VARCHAR(16) NOT NULL CHECK (gate_status IN ('OPEN', 'CLOSED')),
    updated_at     TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE scheduler_leases (
    lease_name VARCHAR(96) PRIMARY KEY,
    owner_id   VARCHAR(128) NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);
