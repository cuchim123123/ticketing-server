CREATE TABLE waiting_rooms (
    campaign_id        UUID PRIMARY KEY,
    queue_order_policy VARCHAR(40) NOT NULL,
    prequeue_opens_at  TIMESTAMP WITH TIME ZONE,
    sales_starts_at    TIMESTAMP WITH TIME ZONE NOT NULL,
    sales_ends_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    permit_ttl_seconds INT NOT NULL DEFAULT 120,
    status             VARCHAR(24) NOT NULL,
    cohort_frozen      BOOLEAN NOT NULL DEFAULT FALSE,
    freeze_seed_hex    VARCHAR(128),
    frozen_at          TIMESTAMP WITH TIME ZONE,
    served_position    BIGINT NOT NULL DEFAULT 0,
    next_rank          BIGINT NOT NULL DEFAULT 0,
    effective_revision BIGINT NOT NULL DEFAULT 1,
    version            BIGINT NOT NULL DEFAULT 0,
    created_at         TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at         TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE waiting_room_performances (
    campaign_id    UUID NOT NULL REFERENCES waiting_rooms (campaign_id) ON DELETE CASCADE,
    performance_id UUID NOT NULL,
    PRIMARY KEY (campaign_id, performance_id)
);

CREATE TABLE queue_entries (
    id              UUID PRIMARY KEY,
    campaign_id     UUID NOT NULL REFERENCES waiting_rooms (campaign_id) ON DELETE RESTRICT,
    customer_id     UUID NOT NULL,
    status          VARCHAR(24) NOT NULL,
    prequeue_member BOOLEAN NOT NULL,
    joined_at       TIMESTAMP WITH TIME ZONE NOT NULL,
    assigned_rank   BIGINT,
    version         BIGINT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE admission_grants (
    id             UUID PRIMARY KEY,
    campaign_id    UUID NOT NULL REFERENCES waiting_rooms (campaign_id) ON DELETE RESTRICT,
    customer_id    UUID NOT NULL,
    queue_entry_id UUID NOT NULL REFERENCES queue_entries (id) ON DELETE RESTRICT,
    status         VARCHAR(24) NOT NULL,
    issued_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    expires_at     TIMESTAMP WITH TIME ZONE NOT NULL,
    version        BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE grant_bindings (
    id                 UUID PRIMARY KEY,
    grant_id           UUID NOT NULL REFERENCES admission_grants (id) ON DELETE RESTRICT,
    performance_id     UUID NOT NULL,
    lane_id            INT NOT NULL,
    binding_generation BIGINT NOT NULL,
    status             VARCHAR(24) NOT NULL,
    signed_evidence    TEXT,
    created_at         TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at         TIMESTAMP WITH TIME ZONE NOT NULL,
    version            BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT uq_grant_binding_gen UNIQUE (grant_id, binding_generation)
);

CREATE TABLE scheduler_leases (
    lease_key   VARCHAR(128) PRIMARY KEY,
    holder_id   VARCHAR(128) NOT NULL,
    lease_until TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE outbox_events (
    id                     UUID PRIMARY KEY,
    aggregate_type         VARCHAR(64) NOT NULL,
    aggregate_id           UUID NOT NULL,
    aggregate_version      BIGINT NOT NULL DEFAULT 0,
    event_type             VARCHAR(128) NOT NULL,
    schema_version         INT NOT NULL DEFAULT 1,
    destination_type       VARCHAR(16) NOT NULL,
    topic_or_queue         VARCHAR(160) NOT NULL,
    partition_or_group_key VARCHAR(160) NOT NULL,
    operation_id           UUID,
    correlation_id         UUID,
    payload_json           TEXT NOT NULL,
    occurred_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    status                 VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    attempt_count          INT NOT NULL DEFAULT 0,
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
