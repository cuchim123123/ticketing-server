CREATE TABLE bookings (
    id                       UUID PRIMARY KEY,
    reservation_id           UUID NOT NULL UNIQUE,
    customer_id              UUID NOT NULL,
    event_id                 UUID NOT NULL,
    performance_id           UUID NOT NULL,
    campaign_id              UUID NOT NULL,
    offer_id                 UUID NOT NULL,
    category_id              UUID NOT NULL,
    quantity                 INT NOT NULL CHECK (quantity > 0),
    unit_price_minor         BIGINT NOT NULL CHECK (unit_price_minor >= 0),
    total_amount_minor       BIGINT NOT NULL CHECK (total_amount_minor >= 0),
    currency                 VARCHAR(3) NOT NULL,
    booking_status           VARCHAR(32) NOT NULL CHECK (
        booking_status IN (
            'PREPARING', 'CHECKOUT_OPEN', 'CONFIRMED', 'UNPAID_CLOSED',
            'CANCELLATION_PENDING', 'CANCELLED', 'REFUND_PENDING', 'REFUNDED', 'QUARANTINED'
        )
    ),
    payment_status           VARCHAR(32) NOT NULL CHECK (
        payment_status IN (
            'PENDING', 'SESSION_READY', 'COLLECTED', 'FAILED',
            'RELEASE_AUTHORIZED', 'REFUND_REQUESTED', 'REFUNDED', 'QUARANTINED'
        )
    ),
    fulfillment_status       VARCHAR(32) NOT NULL CHECK (
        fulfillment_status IN ('NOT_STARTED', 'ISSUANCE_REQUESTED', 'ISSUED', 'AVAILABLE', 'BLOCKED')
    ),
    checkout_deadline        TIMESTAMP WITH TIME ZONE NOT NULL,
    cancellation_enabled     BOOLEAN NOT NULL,
    cancellation_deadline    TIMESTAMP WITH TIME ZONE,
    check_in_closes_at       TIMESTAMP WITH TIME ZONE NOT NULL,
    payment_session_id       UUID,
    release_authorization_id UUID,
    available_verified_at    TIMESTAMP WITH TIME ZONE,
    version                  BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at               TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at               TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE booking_lines (
    id               UUID PRIMARY KEY,
    booking_id       UUID NOT NULL REFERENCES bookings (id) ON DELETE CASCADE,
    line_index       INT NOT NULL,
    offer_id         UUID NOT NULL,
    category_id      UUID NOT NULL,
    quantity         INT NOT NULL,
    unit_price_minor BIGINT NOT NULL,
    line_total_minor BIGINT NOT NULL,
    currency         VARCHAR(3) NOT NULL,
    CONSTRAINT uq_booking_lines_booking_idx UNIQUE (booking_id, line_index)
);

CREATE TABLE scheduler_leases (
    lease_key   VARCHAR(128) PRIMARY KEY,
    holder_id   VARCHAR(128) NOT NULL,
    lease_until TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE cancellation_intents (
    id           UUID PRIMARY KEY,
    booking_id   UUID NOT NULL UNIQUE REFERENCES bookings (id) ON DELETE RESTRICT,
    intent_type  VARCHAR(40) NOT NULL CHECK (
        intent_type IN (
            'UNPAID_WITHDRAWAL', 'PAID_CUSTOMER_CANCELLATION',
            'ORGANIZER_CANCELLATION', 'EXCEPTIONAL_UNAVAILABLE_REFUND'
        )
    ),
    requested_at TIMESTAMP WITH TIME ZONE NOT NULL,
    reason       VARCHAR(256) NOT NULL,
    honored      BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE booking_timeline_events (
    id          UUID PRIMARY KEY,
    booking_id  UUID NOT NULL REFERENCES bookings (id) ON DELETE RESTRICT,
    event_type  VARCHAR(96) NOT NULL,
    detail      TEXT NOT NULL,
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL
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
