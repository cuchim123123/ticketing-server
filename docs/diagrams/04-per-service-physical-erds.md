# 04 — Per-Service Physical Datastore Schemas (Implemented Migrations & Tables)

Each microservice owns its datastore exclusively (`Zero Shared Database`). Physical schemas below match actual Flyway migrations (`services/*/src/main/resources/db/migration/`), DynamoDB tables, Redis Cluster keyspaces, and MongoDB collections.

## 1. Relational Services (PostgreSQL 17 — 7 Isolated Logical DBs)

```mermaid
erDiagram
    identity_users ||--o{ identity_user_roles : has
    identity_users ||--o{ identity_refresh_sessions : authenticates
    identity_customer_groups ||--o{ identity_customer_group_members : contains

    catalog_venues ||--o{ catalog_performances : schedules_non_overlapping
    catalog_events ||--o{ catalog_performances : owns
    catalog_performances ||--o{ catalog_ticket_categories : defines
    catalog_performances ||--o{ catalog_cancellation_barriers : awaits_5_acks

    campaign_sales_campaigns ||--o{ campaign_offers : configures
    campaign_sales_campaigns ||--o{ campaign_activation_barriers : awaits_acks

    admission_waiting_rooms ||--o{ admission_queue_entries : orders_by_hmac
    admission_queue_entries ||--o| admission_permits : binds_cas_lane

    booking_bookings ||--o{ booking_lines : stores_frozen_terms
    booking_bookings ||--o{ booking_cancellation_intents : tracks_cv25

    payment_sessions ||--o{ payment_attempts : enforces_one_unresolved
    payment_attempts ||--o{ payment_refunds : binds_original_provider
    payment_sessions ||--o{ payment_release_authorizations : certifies_safe_release

    ticketing_performance_gates ||--o{ ticketing_entitlements : serializes_cutoff
    ticketing_entitlements ||--o{ ticketing_tickets : issues_es256_qr
    ticketing_tickets ||--o| ticketing_check_ins : enforces_unique_redemption
```

### Technical Reliability Tables (Present Locally in Each Transactional Service)
Every relational service participating in async workflows maintains service-local transactional tables inside the **same `TransactionRunner` commit**:
- `*_inbox_messages` (unique `message_id` consumer deduplication)
- `*_outbox_events` (atomic event persistence relayed by Debezium CDC / outbox publisher)
- `*_idempotency_keys` (command deduplication & deterministic replay response storage)

## 2. Inventory & Reservation Store (`inventory-reservation-service`)

- **Redis Cluster (Hash-tagged `{perf:P:lane:L}`):** Lane stock counters (`C`, `G`, `D[campaign]`, `H`, `S`, `X`, `T`), lane `epoch`, `state`, customer unresolved guard, idempotency map, and pending SQS handoff prefix state manipulated atomically by 11 bundled Lua scripts.
- **DynamoDB Authoritative Durability:**
  - `inventory_ledger` (`PK=lane_pk`, `SK=seq_sk`): Ordered immutable mutation journal & checkpointed reservation state.
  - `inventory_lane_meta` (`PK=lane_pk`): Authoritative lane `epoch`, `status` (`ACTIVE|FENCING|SEALING|REBUILDING|VERIFYING|QUARANTINED`), and sealed sequence boundary.
  - `inventory_poison_staging` (`PK=lane_pk`, `SK=poison_sk`): Durable ADR-01 staging for unprocessable FIFO batches (replaces automatic SQS DLQ).
  - `inventory_outbox` (`PK=event_id`): Atomic post-ledger integration event publication.

## 3. Read Projection Store (`read-projection-service`)

- **MongoDB Replica Set:** Generation-fenced materialized catalog, campaign availability (`sum_lanes min(stock, quota)`), and private customer booking/ticket read views + durable `PUBLIC -> RESTRICTED` visibility tombstones.
- **Projection Redis + S3/CDN:** Isolated cache (`allkeys-lru`), SSE `Last-Event-ID` bounded cursor replay buffers, and versioned immutable public snapshot artifacts.
