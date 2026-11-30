CREATE TABLE sales_campaigns (
    id                 UUID PRIMARY KEY,
    event_id           UUID NOT NULL,
    name               VARCHAR(200) NOT NULL,
    visibility         VARCHAR(16) NOT NULL CHECK (visibility IN ('PUBLIC', 'RESTRICTED')),
    starts_at          TIMESTAMP WITH TIME ZONE NOT NULL,
    ends_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    admission_mode     VARCHAR(16) NOT NULL CHECK (admission_mode IN ('DIRECT', 'CONTROLLED')),
    queue_order_policy VARCHAR(40),
    prequeue_opens_at  TIMESTAMP WITH TIME ZONE,
    permit_ttl_seconds INT NOT NULL DEFAULT 120 CHECK (permit_ttl_seconds BETWEEN 1 AND 3600),
    customer_limit     INT NOT NULL CHECK (customer_limit > 0),
    status             VARCHAR(24) NOT NULL CHECK (
        status IN ('DRAFT', 'ACTIVATING', 'ACTIVE', 'CLOSED', 'CANCELLED')
    ),
    revision           BIGINT NOT NULL DEFAULT 1 CHECK (revision >= 1),
    version            BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    created_at         TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at         TIMESTAMP WITH TIME ZONE NOT NULL
);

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
    created_at                    TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at                    TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uq_campaign_offers_target UNIQUE (campaign_id, performance_id, category_id)
);

CREATE TABLE campaign_revisions (
    id            UUID PRIMARY KEY,
    campaign_id   UUID NOT NULL REFERENCES sales_campaigns (id) ON DELETE RESTRICT,
    revision      BIGINT NOT NULL CHECK (revision >= 1),
    snapshot_json TEXT NOT NULL,
    recorded_at   TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uq_campaign_revisions_num UNIQUE (campaign_id, revision)
);

CREATE TABLE outbox_events (
    id                     UUID PRIMARY KEY,
    aggregate_type         VARCHAR(64) NOT NULL,
    aggregate_id           UUID NOT NULL,
    aggregate_version      BIGINT NOT NULL DEFAULT 0,
    event_type             VARCHAR(96) NOT NULL,
    schema_version         INT NOT NULL DEFAULT 1,
    destination_type       VARCHAR(16) NOT NULL DEFAULT 'KAFKA'
        CHECK (destination_type IN ('KAFKA', 'SQS')),
    topic_or_queue         VARCHAR(160) NOT NULL DEFAULT 'campaign.events',
    partition_or_group_key VARCHAR(160) NOT NULL DEFAULT '',
    operation_id           UUID,
    correlation_id         UUID,
    payload_json           TEXT NOT NULL,
    occurred_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    status                 VARCHAR(32) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    attempt_count          INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at        TIMESTAMP WITH TIME ZONE NOT NULL,
    published_at           TIMESTAMP WITH TIME ZONE
);

CREATE TABLE inbox_events (
    message_id   UUID PRIMARY KEY,
    producer     VARCHAR(64) NOT NULL,
    operation_id UUID NOT NULL,
    message_type VARCHAR(128) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE campaign_barriers (
    campaign_id     UUID NOT NULL REFERENCES sales_campaigns (id) ON DELETE RESTRICT,
    revision        BIGINT NOT NULL CHECK (revision >= 1),
    participant     VARCHAR(64) NOT NULL,
    operation_id    UUID NOT NULL,
    acknowledged_at TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (campaign_id, revision, participant)
);
