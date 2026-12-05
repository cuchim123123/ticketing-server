-- Persist sealed reservation IDs returned by Inventory on performance cancellation barriers
ALTER TABLE performance_barriers
    ADD COLUMN IF NOT EXISTS sealed_reservation_ids_json TEXT;
