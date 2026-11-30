-- Admission & Waiting Room bounded context schema (admission_db)
-- Durable PostgreSQL authority per ADR-03 (Admission Redis is a dedicated accelerator only).

CREATE TABLE waiting_rooms (
    campaign_id        UUID PRIMARY KEY,
    queue_order_policy VARCHAR(40) NOT NULL CHECK (
        queue_order_policy IN ('FIFO', 'RANDOMIZED_PREQUEUE_THEN_FIFO')
    ),
    prequeue_opens_at  TIMESTAMPTZ,
    sales_starts_at    TIMESTAMPTZ NOT NULL,
    sales_ends_at      TIMESTAMPTZ NOT NULL,
    permit_ttl_seconds INT NOT NULL DEFAULT 120 CHECK (permit_ttl_seconds BETWEEN 1 AND 3600),
    status             VARCHAR(24) NOT NULL CHECK (status IN ('PREPARED', 'OPEN', 'PAUSED', 'CLOSED')),
    cohort_frozen      BOOLEAN NOT NULL DEFAULT FALSE,
    freeze_seed_hex    VARCHAR(128),
    frozen_at          TIMESTAMPTZ,
    served_position    BIGINT NOT NULL DEFAULT 0 CHECK (served_position >= 0),
    effective_revision BIGINT NOT NULL DEFAULT 1 CHECK (effective_revision >= 1),
    version            BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at         TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL
);

CREATE TABLE queue_entries (
    id              UUID PRIMARY KEY,
    campaign_id     UUID NOT NULL REFERENCES waiting_rooms (campaign_id) ON DELETE RESTRICT,
    customer_id     UUID NOT NULL,
    status          VARCHAR(24) NOT NULL CHECK (
        status IN ('WAITING', 'GRANTED', 'CONSUMED', 'EXPIRED', 'REVOKED')
    ),
    prequeue_member BOOLEAN NOT NULL,
    joined_at       TIMESTAMPTZ NOT NULL,
    assigned_rank   BIGINT,
    version         BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX uq_queue_entries_active
    ON queue_entries (campaign_id, customer_id)
    WHERE status IN ('WAITING', 'GRANTED');

CREATE INDEX idx_queue_entries_rank ON queue_entries (campaign_id, status, assigned_rank, joined_at);

CREATE TABLE admission_grants (
    id             UUID PRIMARY KEY,
    campaign_id    UUID NOT NULL REFERENCES waiting_rooms (campaign_id) ON DELETE RESTRICT,
    customer_id    UUID NOT NULL,
    queue_entry_id UUID NOT NULL REFERENCES queue_entries (id) ON DELETE RESTRICT,
    status         VARCHAR(24) NOT NULL CHECK (status IN ('ISSUED', 'CONSUMED', 'EXPIRED', 'REVOKED')),
    issued_at      TIMESTAMPTZ NOT NULL,
    expires_at     TIMESTAMPTZ NOT NULL,
    version        BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0)
);

CREATE INDEX idx_admission_grants_campaign_status ON admission_grants (campaign_id, status, expires_at);

CREATE TABLE grant_bindings (
    id                 UUID PRIMARY KEY,
    grant_id           UUID NOT NULL REFERENCES admission_grants (id) ON DELETE RESTRICT,
    performance_id     UUID NOT NULL,
    lane_id            INT NOT NULL CHECK (lane_id >= 0),
    binding_generation BIGINT NOT NULL CHECK (binding_generation >= 1),
    status             VARCHAR(24) NOT NULL CHECK (
        status IN ('PREPARING', 'INSTALLED', 'ACTIVE', 'REVOKING', 'REVOKED', 'CONSUMED')
    ),
    signed_evidence    TEXT,
    created_at         TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL,
    version            BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    CONSTRAINT uq_grant_binding_gen UNIQUE (grant_id, binding_generation)
);

CREATE UNIQUE INDEX uq_grant_binding_one_active
    ON grant_bindings (grant_id)
    WHERE status IN ('PREPARING', 'INSTALLED', 'ACTIVE', 'REVOKING');

CREATE TABLE scheduler_leases (
    lease_key   VARCHAR(128) PRIMARY KEY,
    holder_id   VARCHAR(128) NOT NULL,
    lease_until TIMESTAMPTZ NOT NULL
);

CREATE TABLE outbox_events (
    id                     UUID PRIMARY KEY,
    aggregate_type         VARCHAR(64) NOT NULL,
    aggregate_id           UUID NOT NULL,
    aggregate_version      BIGINT NOT NULL DEFAULT 0,
    event_type             VARCHAR(128) NOT NULL,
    schema_version         INT NOT NULL DEFAULT 1,
    destination_type       VARCHAR(16) NOT NULL CHECK (destination_type IN ('KAFKA', 'SQS')),
    topic_or_queue         VARCHAR(160) NOT NULL,
    partition_or_group_key VARCHAR(160) NOT NULL,
    operation_id           UUID,
    correlation_id         UUID,
    payload_json           TEXT NOT NULL,
    occurred_at            TIMESTAMPTZ NOT NULL,
    status                 VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    attempt_count          INT NOT NULL DEFAULT 0,
    next_attempt_at        TIMESTAMPTZ NOT NULL,
    published_at           TIMESTAMPTZ
);

CREATE TABLE inbox_events (
    message_id   UUID PRIMARY KEY,
    producer     VARCHAR(64) NOT NULL,
    operation_id UUID NOT NULL,
    message_type VARCHAR(128) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL
);
