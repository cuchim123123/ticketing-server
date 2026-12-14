-- AUD-15 / AUD-21: Persist authoritative last_sellable_at cutoff on bookings so unpaid releases
-- and post-cancellation restores compute stillSellable / eligibleForResale accurately and
-- rescheduling updates active bookings cleanly.

ALTER TABLE bookings
    ADD COLUMN IF NOT EXISTS last_sellable_at TIMESTAMPTZ;
