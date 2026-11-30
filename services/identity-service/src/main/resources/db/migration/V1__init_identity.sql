-- Identity & Access bounded context schema (identity_db)
-- Exclusive to services/identity-service/. No cross-service joins or FKs.

CREATE TABLE users (
    id                  UUID PRIMARY KEY,
    normalized_email    VARCHAR(320) NOT NULL UNIQUE,
    display_name        VARCHAR(120) NOT NULL,
    status              VARCHAR(32) NOT NULL CHECK (status IN ('ACTIVE', 'SUSPENDED')),
    eligibility_version BIGINT NOT NULL DEFAULT 1 CHECK (eligibility_version >= 1),
    version             BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at          TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL
);

CREATE TABLE user_credentials (
    user_id             UUID PRIMARY KEY REFERENCES users (id) ON DELETE RESTRICT,
    password_hash       VARCHAR(255) NOT NULL,
    password_changed_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE roles (
    id   UUID PRIMARY KEY,
    code VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(120) NOT NULL
);

CREATE TABLE user_roles (
    user_id     UUID NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    role_id     UUID NOT NULL REFERENCES roles (id) ON DELETE RESTRICT,
    assigned_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, role_id)
);

CREATE TABLE customer_groups (
    id          UUID PRIMARY KEY,
    name        VARCHAR(120) NOT NULL UNIQUE,
    description VARCHAR(500) NOT NULL,
    status      VARCHAR(32) NOT NULL CHECK (status IN ('ACTIVE', 'ARCHIVED')),
    version     BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE customer_group_memberships (
    group_id    UUID NOT NULL REFERENCES customer_groups (id) ON DELETE RESTRICT,
    customer_id UUID NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    joined_at   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (group_id, customer_id)
);

CREATE INDEX idx_customer_group_memberships_customer
    ON customer_group_memberships (customer_id, group_id);

CREATE TABLE refresh_sessions (
    id         UUID PRIMARY KEY,
    user_id    UUID NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    token_hash VARCHAR(128) NOT NULL UNIQUE,
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_refresh_sessions_user_active
    ON refresh_sessions (user_id, expires_at)
    WHERE revoked_at IS NULL;

CREATE TABLE outbox_events (
    id                UUID PRIMARY KEY,
    aggregate_id      UUID NOT NULL,
    aggregate_version BIGINT NOT NULL,
    event_type        VARCHAR(128) NOT NULL,
    schema_version    INT NOT NULL,
    payload           TEXT NOT NULL,
    occurred_at       TIMESTAMPTZ NOT NULL,
    status            VARCHAR(32) NOT NULL CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    attempt_count     INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at   TIMESTAMPTZ NOT NULL,
    published_at      TIMESTAMPTZ
);

CREATE INDEX idx_identity_outbox_pending
    ON outbox_events (next_attempt_at, id)
    WHERE status = 'PENDING';

-- Seed canonical R1 platform roles (Role != CustomerGroup)
INSERT INTO roles (id, code, name) VALUES
    ('01930000-0000-7000-8000-000000000001', 'CUSTOMER', 'Customer'),
    ('01930000-0000-7000-8000-000000000002', 'ORGANIZER_ADMIN', 'Organizer Administrator'),
    ('01930000-0000-7000-8000-000000000003', 'GATE_OPERATOR', 'Gate Check-in Operator');
