-- Pass 2 Wave 4B: checkout deadline enforcement, scheduler leases, and reconciliation indexes.

ALTER TABLE payment_sessions
    ADD COLUMN IF NOT EXISTS checkout_deadline TIMESTAMPTZ;

CREATE TABLE IF NOT EXISTS scheduler_leases (
    lease_name VARCHAR(96) PRIMARY KEY,
    owner_id   VARCHAR(128) NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_payment_sessions_performance
    ON payment_sessions (performance_id);

CREATE INDEX IF NOT EXISTS idx_payment_attempts_status_updated
    ON payment_attempts (status, updated_at);

CREATE INDEX IF NOT EXISTS idx_refund_ops_status_updated
    ON refund_operations (status, updated_at);
