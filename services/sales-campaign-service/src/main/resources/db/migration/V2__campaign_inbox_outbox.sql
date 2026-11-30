-- Sales Campaign P00 reconciliation: inbox deduplication and Kafka/SQS outbox routing columns.

ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS aggregate_version BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS schema_version INT NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS destination_type VARCHAR(16) NOT NULL DEFAULT 'KAFKA'
        CHECK (destination_type IN ('KAFKA', 'SQS')),
    ADD COLUMN IF NOT EXISTS topic_or_queue VARCHAR(160) NOT NULL DEFAULT 'campaign.events',
    ADD COLUMN IF NOT EXISTS partition_or_group_key VARCHAR(160) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS operation_id UUID,
    ADD COLUMN IF NOT EXISTS correlation_id UUID,
    ADD COLUMN IF NOT EXISTS status VARCHAR(32) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    ADD COLUMN IF NOT EXISTS attempt_count INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

CREATE INDEX IF NOT EXISTS idx_campaign_outbox_pending
    ON outbox_events (destination_type, next_attempt_at, id)
    WHERE status = 'PENDING';

CREATE TABLE IF NOT EXISTS inbox_events (
    message_id   UUID PRIMARY KEY,
    producer     VARCHAR(64) NOT NULL,
    operation_id UUID NOT NULL,
    message_type VARCHAR(128) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_campaign_inbox_operation ON inbox_events (operation_id);
