-- Admission P03/Pass-2 remediation: atomic row-locked next_rank, performance-to-room mapping for
-- real cancellation barriers, and claimable outbox index.

ALTER TABLE waiting_rooms
    ADD COLUMN IF NOT EXISTS next_rank BIGINT NOT NULL DEFAULT 0 CHECK (next_rank >= 0);

CREATE TABLE IF NOT EXISTS waiting_room_performances (
    campaign_id    UUID NOT NULL REFERENCES waiting_rooms (campaign_id) ON DELETE CASCADE,
    performance_id UUID NOT NULL,
    PRIMARY KEY (campaign_id, performance_id)
);

CREATE INDEX IF NOT EXISTS idx_waiting_room_performances_perf
    ON waiting_room_performances (performance_id);

CREATE INDEX IF NOT EXISTS idx_admission_outbox_pending
    ON outbox_events (destination_type, next_attempt_at, id)
    WHERE status = 'PENDING';
