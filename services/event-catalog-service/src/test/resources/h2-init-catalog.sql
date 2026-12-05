CREATE TABLE events (
    id          UUID PRIMARY KEY,
    slug        VARCHAR(160) NOT NULL UNIQUE,
    title       VARCHAR(200) NOT NULL,
    description TEXT NOT NULL,
    status      VARCHAR(32) NOT NULL CHECK (status IN ('DRAFT', 'PUBLISHED', 'ARCHIVED')),
    version     BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at  TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE venues (
    id         UUID PRIMARY KEY,
    name       VARCHAR(200) NOT NULL,
    address    VARCHAR(400) NOT NULL,
    timezone   VARCHAR(64) NOT NULL,
    status     VARCHAR(32) NOT NULL CHECK (status IN ('ACTIVE', 'INACTIVE')),
    version    BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE performances (
    id                    UUID PRIMARY KEY,
    event_id              UUID NOT NULL REFERENCES events (id) ON DELETE RESTRICT,
    venue_id              UUID NOT NULL REFERENCES venues (id) ON DELETE RESTRICT,
    starts_at             TIMESTAMP WITH TIME ZONE NOT NULL,
    ends_at               TIMESTAMP WITH TIME ZONE NOT NULL,
    last_sellable_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    check_in_opens_at     TIMESTAMP WITH TIME ZONE NOT NULL,
    check_in_closes_at    TIMESTAMP WITH TIME ZONE NOT NULL,
    cancellation_enabled  BOOLEAN NOT NULL,
    cancellation_deadline TIMESTAMP WITH TIME ZONE,
    status                VARCHAR(32) NOT NULL CHECK (
        status IN ('DRAFT', 'PUBLISHING', 'PUBLISHED', 'COMPLETED', 'CANCELLATION_PENDING', 'CANCELLED')
    ),
    version               BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT chk_performance_window CHECK (starts_at < ends_at),
    CONSTRAINT chk_checkin_window CHECK (check_in_opens_at < check_in_closes_at),
    CONSTRAINT chk_cancellation_disjoint CHECK (
        (NOT cancellation_enabled AND cancellation_deadline IS NULL)
        OR (cancellation_enabled AND cancellation_deadline IS NOT NULL AND cancellation_deadline < check_in_opens_at)
    )
);

CREATE TABLE ticket_categories (
    id                  UUID PRIMARY KEY,
    performance_id      UUID NOT NULL REFERENCES performances (id) ON DELETE RESTRICT,
    code                VARCHAR(64) NOT NULL,
    name                VARCHAR(160) NOT NULL,
    configured_capacity INT NOT NULL CHECK (configured_capacity > 0),
    status              VARCHAR(32) NOT NULL CHECK (status IN ('ACTIVE', 'INACTIVE')),
    version             BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at          TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at          TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uq_ticket_categories_perf_code UNIQUE (performance_id, code)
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

CREATE TABLE performance_barriers (
    performance_id           UUID NOT NULL REFERENCES performances (id) ON DELETE RESTRICT,
    barrier_type             VARCHAR(32) NOT NULL CHECK (barrier_type IN ('PUBLISH', 'RESCHEDULE', 'CANCEL')),
    participant              VARCHAR(64) NOT NULL,
    operation_id             UUID NOT NULL,
    sealed_reservation_count    INT NOT NULL DEFAULT 0 CHECK (sealed_reservation_count >= 0),
    sealed_reservation_ids_json TEXT,
    acknowledged_at             TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (performance_id, barrier_type, participant)
);
