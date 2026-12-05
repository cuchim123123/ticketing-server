-- Booking Pass-2 remediation: multi-line commercial preservation and DB-leased sweeper coordination.

CREATE TABLE IF NOT EXISTS booking_lines (
    id               UUID PRIMARY KEY,
    booking_id       UUID NOT NULL REFERENCES bookings (id) ON DELETE CASCADE,
    line_index       INT NOT NULL CHECK (line_index >= 0),
    offer_id         UUID NOT NULL,
    category_id      UUID NOT NULL,
    quantity         INT NOT NULL CHECK (quantity > 0),
    unit_price_minor BIGINT NOT NULL CHECK (unit_price_minor >= 0),
    line_total_minor BIGINT NOT NULL CHECK (line_total_minor >= 0),
    currency         VARCHAR(3) NOT NULL,
    CONSTRAINT uq_booking_lines_booking_idx UNIQUE (booking_id, line_index)
);

CREATE INDEX IF NOT EXISTS idx_booking_lines_booking ON booking_lines (booking_id);

CREATE TABLE IF NOT EXISTS scheduler_leases (
    lease_key   VARCHAR(128) PRIMARY KEY,
    holder_id   VARCHAR(128) NOT NULL,
    lease_until TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_bookings_checkout_expiry
    ON bookings (booking_status, checkout_deadline)
    WHERE booking_status IN ('PREPARING', 'CHECKOUT_OPEN');

CREATE INDEX IF NOT EXISTS idx_bookings_checkin_close_k
    ON bookings (booking_status, payment_status, check_in_closes_at)
    WHERE booking_status = 'CONFIRMED' AND available_verified_at IS NULL;
