-- P05: Reconcile refund_operations and release_authorizations with P05 JPA entities on PostgreSQL 17 (CV-07, CV-23, CV-24).

ALTER TABLE refund_operations
    RENAME COLUMN refund_amount_minor_units TO amount_minor_units;

ALTER TABLE refund_operations
    ADD COLUMN IF NOT EXISTS booking_id UUID;

UPDATE refund_operations r
SET booking_id = s.booking_id
FROM payment_sessions s
WHERE r.payment_session_id = s.id AND r.booking_id IS NULL;

ALTER TABLE refund_operations
    ALTER COLUMN booking_id SET NOT NULL,
    ALTER COLUMN reason TYPE VARCHAR(256);

CREATE INDEX IF NOT EXISTS idx_refund_ops_session ON refund_operations (payment_session_id);

ALTER TABLE release_authorizations
    ALTER COLUMN reason TYPE VARCHAR(160);
