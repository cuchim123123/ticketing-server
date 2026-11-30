-- Identity P00 reconciliation: refresh session families for reuse detection,
-- explicit Kafka/SQS outbox routing metadata, and transactional inbox.

ALTER TABLE refresh_sessions
    ADD COLUMN session_family_id UUID NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000';

UPDATE refresh_sessions SET session_family_id = id WHERE session_family_id = '00000000-0000-0000-0000-000000000000';

ALTER TABLE refresh_sessions
    ALTER COLUMN session_family_id DROP DEFAULT;

ALTER TABLE refresh_sessions
    ADD COLUMN replaced_by_session_id UUID;

CREATE INDEX idx_refresh_sessions_family
    ON refresh_sessions (session_family_id);

ALTER TABLE outbox_events
    ADD COLUMN destination_type VARCHAR(16) NOT NULL DEFAULT 'KAFKA'
        CHECK (destination_type IN ('KAFKA', 'SQS'));

ALTER TABLE outbox_events
    ADD COLUMN topic_or_queue VARCHAR(160) NOT NULL DEFAULT 'ticketing.identity.events.v1';

ALTER TABLE outbox_events
    ADD COLUMN partition_or_group_key VARCHAR(160);

ALTER TABLE outbox_events
    ADD COLUMN operation_id UUID;

ALTER TABLE outbox_events
    ADD COLUMN correlation_id UUID;

CREATE TABLE inbox_events (
    message_id   UUID PRIMARY KEY,
    producer     VARCHAR(64) NOT NULL,
    operation_id UUID NOT NULL,
    message_type VARCHAR(128) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_identity_inbox_operation ON inbox_events (operation_id);
