-- Event Catalog bounded context schema (catalog_db)
-- Exclusive to services/event-catalog-service/. Requires btree_gist extension for venue non-overlap.

CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE events (
    id          UUID PRIMARY KEY,
    slug        VARCHAR(160) NOT NULL UNIQUE,
    title       VARCHAR(200) NOT NULL,
    description TEXT NOT NULL,
    status      VARCHAR(32) NOT NULL CHECK (status IN ('DRAFT', 'PUBLISHED', 'ARCHIVED')),
    version     BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE event_media (
    id            UUID PRIMARY KEY,
    event_id      UUID NOT NULL REFERENCES events (id) ON DELETE RESTRICT,
    object_key    VARCHAR(512) NOT NULL,
    media_type    VARCHAR(32) NOT NULL,
    display_order INT NOT NULL DEFAULT 0 CHECK (display_order >= 0)
);

CREATE TABLE venues (
    id         UUID PRIMARY KEY,
    name       VARCHAR(200) NOT NULL,
    address    VARCHAR(400) NOT NULL,
    timezone   VARCHAR(64) NOT NULL,
    status     VARCHAR(32) NOT NULL CHECK (status IN ('ACTIVE', 'INACTIVE')),
    version    BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE performances (
    id                    UUID PRIMARY KEY,
    event_id              UUID NOT NULL REFERENCES events (id) ON DELETE RESTRICT,
    venue_id              UUID NOT NULL REFERENCES venues (id) ON DELETE RESTRICT,
    starts_at             TIMESTAMPTZ NOT NULL,
    ends_at               TIMESTAMPTZ NOT NULL,
    last_sellable_at      TIMESTAMPTZ NOT NULL,
    check_in_opens_at     TIMESTAMPTZ NOT NULL,
    check_in_closes_at    TIMESTAMPTZ NOT NULL,
    cancellation_enabled  BOOLEAN NOT NULL,
    cancellation_deadline TIMESTAMPTZ,
    status                VARCHAR(32) NOT NULL CHECK (
        status IN ('DRAFT', 'PUBLISHING', 'PUBLISHED', 'COMPLETED', 'CANCELLATION_PENDING', 'CANCELLED')
    ),
    version               BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at            TIMESTAMPTZ NOT NULL,
    updated_at            TIMESTAMPTZ NOT NULL,
    CONSTRAINT chk_performance_window CHECK (starts_at < ends_at),
    CONSTRAINT chk_checkin_window CHECK (check_in_opens_at < check_in_closes_at),
    CONSTRAINT chk_cancellation_disjoint CHECK (
        (NOT cancellation_enabled AND cancellation_deadline IS NULL)
        OR (cancellation_enabled AND cancellation_deadline IS NOT NULL AND cancellation_deadline < check_in_opens_at)
    ),
    CONSTRAINT excl_venue_schedule_overlap EXCLUDE USING gist (
        venue_id WITH =,
        tstzrange(starts_at, ends_at, '[)') WITH &&
    ) WHERE (status IN ('PUBLISHING', 'PUBLISHED'))
);

CREATE INDEX idx_performances_event ON performances (event_id, starts_at);
CREATE INDEX idx_performances_venue ON performances (venue_id, starts_at);

CREATE TABLE ticket_categories (
    id                  UUID PRIMARY KEY,
    performance_id      UUID NOT NULL REFERENCES performances (id) ON DELETE RESTRICT,
    code                VARCHAR(64) NOT NULL,
    name                VARCHAR(160) NOT NULL,
    configured_capacity INT NOT NULL CHECK (configured_capacity > 0),
    status              VARCHAR(32) NOT NULL CHECK (status IN ('ACTIVE', 'INACTIVE')),
    version             BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at          TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_ticket_categories_perf_code UNIQUE (performance_id, code)
);

CREATE TABLE catalog_workflow_operations (
    id             UUID PRIMARY KEY,
    performance_id UUID NOT NULL REFERENCES performances (id) ON DELETE RESTRICT,
    workflow_type  VARCHAR(48) NOT NULL CHECK (workflow_type IN ('PUBLICATION', 'RESCHEDULING', 'CANCELLATION')),
    status         VARCHAR(32) NOT NULL CHECK (status IN ('PENDING', 'COMPLETED', 'FAILED')),
    actor_id       UUID NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL
);
