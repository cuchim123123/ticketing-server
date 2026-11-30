-- P04: Durable lifecycle barrier acknowledgements for performance publication, reschedule, and cancellation.

CREATE TABLE performance_barriers (
    performance_id           UUID NOT NULL REFERENCES performances (id) ON DELETE RESTRICT,
    barrier_type             VARCHAR(32) NOT NULL CHECK (barrier_type IN ('PUBLISH', 'RESCHEDULE', 'CANCEL')),
    participant              VARCHAR(64) NOT NULL,
    operation_id             UUID NOT NULL,
    sealed_reservation_count INT NOT NULL DEFAULT 0 CHECK (sealed_reservation_count >= 0),
    acknowledged_at          TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (performance_id, barrier_type, participant)
);
