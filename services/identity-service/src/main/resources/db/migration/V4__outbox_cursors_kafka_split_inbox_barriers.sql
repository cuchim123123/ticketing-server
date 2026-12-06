-- Pass 1 Architecture Remediation (AUD-01, AUD-04):
-- Dedicated append-only kafka_outbox_events + kafka_outbox_cursors + fenced scheduler_leases
-- for Debezium CDC isolation, 3-phase fallback relay, and bounded retention pruning.

CREATE TABLE IF NOT EXISTS kafka_outbox_events (
    id                UUID PRIMARY KEY,
    aggregate_type    VARCHAR(64) NOT NULL,
    aggregate_id      UUID NOT NULL,
    aggregate_version BIGINT NOT NULL DEFAULT 0,
    event_type        VARCHAR(128) NOT NULL,
    schema_version    INT NOT NULL DEFAULT 1,
    topic             VARCHAR(160) NOT NULL,
    partition_key     VARCHAR(160) NOT NULL,
    group_sequence    BIGINT NOT NULL CHECK (group_sequence >= 1),
    operation_id      UUID,
    correlation_id    UUID,
    payload_json      TEXT NOT NULL,
    occurred_at       TIMESTAMPTZ NOT NULL,
    published_at      TIMESTAMPTZ,
    CONSTRAINT uq_identity_kafka_outbox_group_seq UNIQUE (partition_key, group_sequence)
);

CREATE INDEX IF NOT EXISTS idx_identity_kafka_outbox_occurred
    ON kafka_outbox_events (occurred_at);

CREATE TABLE IF NOT EXISTS kafka_outbox_cursors (
    group_key          VARCHAR(160) PRIMARY KEY,
    last_issued_seq    BIGINT NOT NULL DEFAULT 0 CHECK (last_issued_seq >= 0),
    last_published_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_published_seq >= 0),
    next_attempt_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    attempt_count      INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    quarantined        BOOLEAN NOT NULL DEFAULT FALSE,
    last_error         TEXT,
    lease_owner        VARCHAR(128),
    lease_until        TIMESTAMPTZ,
    fence_token        BIGINT NOT NULL DEFAULT 0 CHECK (fence_token >= 0)
);

CREATE INDEX IF NOT EXISTS idx_identity_kafka_cursors_ready
    ON kafka_outbox_cursors (next_attempt_at, group_key)
    WHERE last_published_seq < last_issued_seq AND quarantined = FALSE;

CREATE TABLE IF NOT EXISTS scheduler_leases (
    lease_name  VARCHAR(96) PRIMARY KEY,
    owner_id    VARCHAR(128) NOT NULL,
    expires_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL,
    fence_epoch BIGINT NOT NULL DEFAULT 0
);
