-- AUD-20: Persist waiting-room visibility & eligible customer groups for RESTRICTED enforcement
-- and track revoke_pending on grant_bindings so failed installs, expired grants, and closed
-- waiting rooms reliably revoke Inventory lane bindings until confirmed.

ALTER TABLE waiting_rooms
    ADD COLUMN IF NOT EXISTS visibility VARCHAR(24) NOT NULL DEFAULT 'PUBLIC',
    ADD COLUMN IF NOT EXISTS eligible_group_ids TEXT NOT NULL DEFAULT '';

ALTER TABLE grant_bindings
    ADD COLUMN IF NOT EXISTS revoke_pending BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_grant_bindings_revoke_pending
    ON grant_bindings (updated_at)
    WHERE revoke_pending = TRUE;
