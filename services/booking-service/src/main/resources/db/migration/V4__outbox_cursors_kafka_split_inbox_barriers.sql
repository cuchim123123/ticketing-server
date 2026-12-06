-- Pass 1 Architecture Remediation (AUD-01, AUD-02, AUD-03, AUD-04, AUD-05, AUD-06):
-- 1. Dedicated append-only kafka_outbox_events + kafka_outbox_cursors for Debezium CDC isolation
--    (zero SQS snapshot leakage, bounded retention pruning, multi-replica ordered fallback relay).
-- 2. Per-group SQS outbox_group_cursors with commit-ordered contiguous group_sequence and fence_token
--    (eliminating SKIP LOCKED group splitting and in-transaction broker RPCs).
-- 3. Consumer prerequisite-preserving poison quarantine (inbox_group_barriers, inbox_retry_state,
--    inbox_dead_letters).
-- 4. Fenced scheduler leases (fence_epoch) and durable organizer_cancellation_cursors.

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
    CONSTRAINT uq_booking_kafka_outbox_group_seq UNIQUE (partition_key, group_sequence)
);

CREATE INDEX IF NOT EXISTS idx_booking_kafka_outbox_aggregate
    ON kafka_outbox_events (aggregate_id, occurred_at, group_sequence);

CREATE INDEX IF NOT EXISTS idx_booking_kafka_outbox_occurred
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

CREATE INDEX IF NOT EXISTS idx_booking_kafka_cursors_ready
    ON kafka_outbox_cursors (next_attempt_at, group_key)
    WHERE last_published_seq < last_issued_seq AND quarantined = FALSE;

CREATE TABLE IF NOT EXISTS outbox_group_cursors (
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

CREATE INDEX IF NOT EXISTS idx_booking_outbox_cursors_ready
    ON outbox_group_cursors (next_attempt_at, group_key)
    WHERE last_published_seq < last_issued_seq AND quarantined = FALSE;

ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS group_sequence BIGINT NOT NULL DEFAULT 0;

CREATE UNIQUE INDEX IF NOT EXISTS uq_booking_outbox_group_seq
    ON outbox_events (partition_or_group_key, group_sequence)
    WHERE group_sequence > 0;

CREATE INDEX IF NOT EXISTS idx_booking_outbox_group_pending
    ON outbox_events (partition_or_group_key, group_sequence)
    WHERE status = 'PENDING';

CREATE TABLE IF NOT EXISTS inbox_group_barriers (
    group_key         VARCHAR(160) PRIMARY KEY,
    quarantined       BOOLEAN NOT NULL DEFAULT FALSE,
    poison_message_id UUID,
    command_type      VARCHAR(128),
    reason            TEXT,
    quarantined_at    TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS inbox_retry_state (
    message_id    UUID PRIMARY KEY,
    group_key     VARCHAR(160) NOT NULL,
    attempt_count INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    last_error    TEXT,
    updated_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS inbox_dead_letters (
    id           UUID PRIMARY KEY,
    message_id   UUID NOT NULL,
    group_key    VARCHAR(160) NOT NULL,
    command_type VARCHAR(128) NOT NULL,
    payload_json TEXT NOT NULL,
    reason       TEXT NOT NULL,
    stage_order  BIGINT GENERATED ALWAYS AS IDENTITY NOT NULL,
    staged_at    TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_booking_dead_letters_group
    ON inbox_dead_letters (group_key, stage_order);

ALTER TABLE scheduler_leases
    ADD COLUMN IF NOT EXISTS fence_epoch BIGINT NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS organizer_cancellation_cursors (
    performance_id  UUID PRIMARY KEY,
    operation_id    UUID NOT NULL,
    last_booking_id UUID,
    completed       BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at      TIMESTAMPTZ NOT NULL
);
