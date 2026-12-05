CREATE TABLE users (
    id                  UUID PRIMARY KEY,
    normalized_email    VARCHAR(320) NOT NULL UNIQUE,
    display_name        VARCHAR(120) NOT NULL,
    status              VARCHAR(32) NOT NULL CHECK (status IN ('ACTIVE', 'SUSPENDED')),
    eligibility_version BIGINT NOT NULL DEFAULT 1 CHECK (eligibility_version >= 1),
    version             BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at          TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at          TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE user_credentials (
    user_id             UUID PRIMARY KEY REFERENCES users (id) ON DELETE RESTRICT,
    password_hash       VARCHAR(255) NOT NULL,
    password_changed_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE roles (
    id   UUID PRIMARY KEY,
    code VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(120) NOT NULL
);

CREATE TABLE user_roles (
    user_id     UUID NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    role_id     UUID NOT NULL REFERENCES roles (id) ON DELETE RESTRICT,
    assigned_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, role_id)
);

CREATE TABLE customer_groups (
    id          UUID PRIMARY KEY,
    name        VARCHAR(120) NOT NULL UNIQUE,
    description VARCHAR(500) NOT NULL,
    status      VARCHAR(32) NOT NULL CHECK (status IN ('ACTIVE', 'ARCHIVED')),
    version     BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at  TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE customer_group_memberships (
    group_id    UUID NOT NULL REFERENCES customer_groups (id) ON DELETE RESTRICT,
    customer_id UUID NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    joined_at   TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (group_id, customer_id)
);

CREATE TABLE refresh_sessions (
    id                     UUID PRIMARY KEY,
    user_id                UUID NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    session_family_id      UUID NOT NULL,
    replaced_by_session_id UUID,
    token_hash             VARCHAR(128) NOT NULL UNIQUE,
    expires_at             TIMESTAMP WITH TIME ZONE NOT NULL,
    revoked_at             TIMESTAMP WITH TIME ZONE,
    created_at             TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE outbox_events (
    id                     UUID PRIMARY KEY,
    aggregate_id           UUID NOT NULL,
    aggregate_version      BIGINT NOT NULL,
    event_type             VARCHAR(128) NOT NULL,
    schema_version         INT NOT NULL,
    payload                TEXT NOT NULL,
    occurred_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    status                 VARCHAR(32) NOT NULL CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    attempt_count          INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at        TIMESTAMP WITH TIME ZONE NOT NULL,
    published_at           TIMESTAMP WITH TIME ZONE,
    destination_type       VARCHAR(16) NOT NULL DEFAULT 'KAFKA',
    topic_or_queue         VARCHAR(160) NOT NULL DEFAULT 'ticketing.identity.events.v1',
    partition_or_group_key VARCHAR(160),
    operation_id           UUID,
    correlation_id         UUID
);

CREATE TABLE inbox_events (
    message_id   UUID PRIMARY KEY,
    producer     VARCHAR(64) NOT NULL,
    operation_id UUID NOT NULL,
    message_type VARCHAR(128) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);

INSERT INTO roles (id, code, name) VALUES
    ('01930000-0000-7000-8000-000000000001', 'CUSTOMER', 'Customer'),
    ('01930000-0000-7000-8000-000000000002', 'ORGANIZER_ADMIN', 'Organizer Administrator'),
    ('01930000-0000-7000-8000-000000000003', 'GATE_OPERATOR', 'Gate Check-in Operator'),
    ('01930000-0000-7000-8000-000000000004', 'INTERNAL_SERVICE', 'Internal Service');
