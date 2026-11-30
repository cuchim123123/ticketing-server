-- P04: Durable revision activation barriers for sales campaigns.

CREATE TABLE campaign_barriers (
    campaign_id     UUID NOT NULL REFERENCES sales_campaigns (id) ON DELETE RESTRICT,
    revision        BIGINT NOT NULL CHECK (revision >= 1),
    participant     VARCHAR(64) NOT NULL,
    operation_id    UUID NOT NULL,
    acknowledged_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (campaign_id, revision, participant)
);
