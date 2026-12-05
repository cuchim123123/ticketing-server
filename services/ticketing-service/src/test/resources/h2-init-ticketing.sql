CREATE TABLE performance_gates (
    performance_id        UUID PRIMARY KEY,
    gate_status           VARCHAR(16) NOT NULL CHECK (gate_status IN ('OPEN', 'CLOSED')),
    check_in_opens_at     TIMESTAMP WITH TIME ZONE NOT NULL,
    check_in_closes_at    TIMESTAMP WITH TIME ZONE NOT NULL,
    cancellation_enabled  BOOLEAN NOT NULL,
    cancellation_deadline TIMESTAMP WITH TIME ZONE,
    version               BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    updated_at            TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE booking_entitlements (
    booking_id            UUID PRIMARY KEY,
    performance_id        UUID NOT NULL,
    customer_id           UUID NOT NULL,
    expected_quantity     INT NOT NULL CHECK (expected_quantity >= 0),
    entitlement_status    VARCHAR(16) NOT NULL CHECK (entitlement_status IN ('ACTIVE', 'BLOCKED')),
    availability_status   VARCHAR(16) NOT NULL CHECK (availability_status IN ('PENDING', 'CREATED', 'AVAILABLE', 'BLOCKED')),
    available_verified_at TIMESTAMP WITH TIME ZONE,
    blocked_reason        VARCHAR(256),
    version               BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at            TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE tickets (
    id                 UUID PRIMARY KEY,
    booking_id         UUID NOT NULL REFERENCES booking_entitlements (booking_id) ON DELETE RESTRICT,
    performance_id     UUID NOT NULL,
    category_id        UUID NOT NULL,
    customer_id        UUID NOT NULL,
    line_index         INT NOT NULL CHECK (line_index >= 0),
    ordinal            INT NOT NULL CHECK (ordinal >= 1),
    status             VARCHAR(16) NOT NULL CHECK (status IN ('UNUSED', 'USED', 'BLOCKED')),
    credential_version INT NOT NULL DEFAULT 1 CHECK (credential_version >= 1),
    credential_key_id  VARCHAR(64) NOT NULL,
    credential_jws     TEXT NOT NULL,
    version            BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    issued_at          TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at         TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uq_tickets_booking_line_ordinal UNIQUE (booking_id, line_index, ordinal)
);

CREATE TABLE ticket_check_ins (
    ticket_id        UUID PRIMARY KEY REFERENCES tickets (id) ON DELETE RESTRICT,
    performance_id   UUID NOT NULL,
    gate_operator_id UUID NOT NULL,
    checked_in_at    TIMESTAMP WITH TIME ZONE NOT NULL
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

CREATE TABLE scheduler_leases (
    lease_name VARCHAR(96) PRIMARY KEY,
    owner_id   VARCHAR(128) NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);
