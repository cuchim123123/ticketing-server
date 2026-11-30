-- P05: Durable refund operations and safe-release authorizations (CV-07, CV-23, CV-24).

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
    created_at                TIMESTAMPTZ NOT NULL,
    updated_at                TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_refund_ops_session ON refund_operations (payment_session_id);

CREATE TABLE release_authorizations (
    id                 UUID PRIMARY KEY,
    booking_id         UUID NOT NULL UNIQUE,
    payment_session_id UUID,
    reason             VARCHAR(160) NOT NULL,
    authorized_at      TIMESTAMPTZ NOT NULL
);
