-- Pass 2 Wave 4C: ticket optimistic versioning, scheduler leases, and operational indexes.

ALTER TABLE tickets
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0);

CREATE TABLE IF NOT EXISTS scheduler_leases (
    lease_name VARCHAR(96) PRIMARY KEY,
    owner_id   VARCHAR(128) NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_ticketing_outbox_pending
    ON outbox_events (destination_type, next_attempt_at, id)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_entitlements_created
    ON booking_entitlements (availability_status, updated_at)
    WHERE availability_status = 'CREATED';

CREATE INDEX IF NOT EXISTS idx_tickets_performance_status
    ON tickets (performance_id, status);
