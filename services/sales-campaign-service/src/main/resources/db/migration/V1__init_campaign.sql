-- Sales Campaign bounded context schema (campaign_db)
-- Exclusive to services/sales-campaign-service/.
-- Enforces CR-001 (generic campaign configuration without campaign-type enum),
-- BP-001..007 visibility/eligibility/admission policies, minor-unit pricing,
-- and explicit GENERAL vs DEDICATED inventory sourcing without automatic fallback.

CREATE TABLE sales_campaigns (
    id                 UUID PRIMARY KEY,
    event_id           UUID NOT NULL,
    name               VARCHAR(200) NOT NULL,
    visibility         VARCHAR(16) NOT NULL CHECK (visibility IN ('PUBLIC', 'RESTRICTED')),
    starts_at          TIMESTAMPTZ NOT NULL,
    ends_at            TIMESTAMPTZ NOT NULL,
    admission_mode     VARCHAR(16) NOT NULL CHECK (admission_mode IN ('DIRECT', 'CONTROLLED')),
    queue_order_policy VARCHAR(40) CHECK (
        queue_order_policy IS NULL
        OR queue_order_policy IN ('FIFO', 'RANDOMIZED_PREQUEUE_THEN_FIFO')
    ),
    prequeue_opens_at  TIMESTAMPTZ,
    permit_ttl_seconds INT NOT NULL DEFAULT 120 CHECK (permit_ttl_seconds BETWEEN 1 AND 3600),
    customer_limit     INT NOT NULL CHECK (customer_limit > 0),
    status             VARCHAR(24) NOT NULL CHECK (
        status IN ('DRAFT', 'ACTIVATING', 'ACTIVE', 'CLOSED', 'CANCELLED')
    ),
    revision           BIGINT NOT NULL DEFAULT 1 CHECK (revision >= 1),
    version            BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at         TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL,
    CONSTRAINT chk_campaign_window CHECK (starts_at < ends_at),
    CONSTRAINT chk_campaign_admission CHECK (
        (admission_mode = 'DIRECT' AND queue_order_policy IS NULL AND prequeue_opens_at IS NULL)
        OR (admission_mode = 'CONTROLLED' AND queue_order_policy IS NOT NULL
            AND (prequeue_opens_at IS NULL OR (queue_order_policy = 'RANDOMIZED_PREQUEUE_THEN_FIFO' AND prequeue_opens_at < starts_at)))
    )
);

CREATE INDEX idx_sales_campaigns_event ON sales_campaigns (event_id, starts_at);

CREATE TABLE campaign_eligible_groups (
    campaign_id       UUID NOT NULL REFERENCES sales_campaigns (id) ON DELETE CASCADE,
    customer_group_id UUID NOT NULL,
    PRIMARY KEY (campaign_id, customer_group_id)
);

CREATE TABLE campaign_offers (
    id                            UUID PRIMARY KEY,
    campaign_id                   UUID NOT NULL REFERENCES sales_campaigns (id) ON DELETE RESTRICT,
    performance_id                UUID NOT NULL,
    category_id                   UUID NOT NULL,
    price_amount                  BIGINT NOT NULL CHECK (price_amount >= 0),
    currency                      VARCHAR(3) NOT NULL,
    inventory_source_type         VARCHAR(16) NOT NULL CHECK (inventory_source_type IN ('GENERAL', 'DEDICATED')),
    requested_allocation_quantity INT,
    quantity_cap                  INT,
    status                        VARCHAR(16) NOT NULL CHECK (status IN ('ACTIVE', 'INACTIVE')),
    version                       BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at                    TIMESTAMPTZ NOT NULL,
    updated_at                    TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_campaign_offers_target UNIQUE (campaign_id, performance_id, category_id),
    CONSTRAINT chk_offer_sourcing CHECK (
        (inventory_source_type = 'GENERAL' AND requested_allocation_quantity IS NULL)
        OR (inventory_source_type = 'DEDICATED' AND requested_allocation_quantity IS NOT NULL AND requested_allocation_quantity > 0)
    ),
    CONSTRAINT chk_offer_cap CHECK (
        quantity_cap IS NULL
        OR (quantity_cap > 0 AND (requested_allocation_quantity IS NULL OR quantity_cap <= requested_allocation_quantity))
    )
);

CREATE INDEX idx_campaign_offers_campaign ON campaign_offers (campaign_id);

CREATE TABLE campaign_revisions (
    id            UUID PRIMARY KEY,
    campaign_id   UUID NOT NULL REFERENCES sales_campaigns (id) ON DELETE RESTRICT,
    revision      BIGINT NOT NULL CHECK (revision >= 1),
    snapshot_json TEXT NOT NULL,
    recorded_at   TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_campaign_revisions_num UNIQUE (campaign_id, revision)
);

CREATE TABLE outbox_events (
    id             UUID PRIMARY KEY,
    aggregate_type VARCHAR(64) NOT NULL,
    aggregate_id   UUID NOT NULL,
    event_type     VARCHAR(96) NOT NULL,
    payload_json   TEXT NOT NULL,
    occurred_at    TIMESTAMPTZ NOT NULL,
    published_at   TIMESTAMPTZ
);

CREATE INDEX idx_campaign_outbox_unpublished ON outbox_events (occurred_at) WHERE published_at IS NULL;
