-- AUD-17: Scope payment_attempts idempotency_key uniqueness to payment_session_id so distinct
-- bookings/sessions never collide on identical client Idempotency-Key headers, and add optimistic
-- lock version to refund_operations.

ALTER TABLE payment_attempts
    DROP CONSTRAINT IF EXISTS payment_attempts_idempotency_key_key;

DROP INDEX IF EXISTS payment_attempts_idempotency_key_key;

ALTER TABLE payment_attempts
    ADD CONSTRAINT uq_payment_attempts_session_idem UNIQUE (payment_session_id, idempotency_key);

ALTER TABLE refund_operations
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;
