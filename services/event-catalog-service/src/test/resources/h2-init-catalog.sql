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
