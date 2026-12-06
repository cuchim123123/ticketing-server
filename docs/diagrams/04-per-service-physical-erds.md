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
    catalog_performances ||--o{ cancellation_barriers : awaits_5_acks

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

- **Redis Cluster (Hash-tagged `{perf:P:lane:L}`):** Lane stock counters (`C`, `G`, `D[campaign]`, `H`, `S`, `X`, `T`), lane `epoch`, `state`, `owner`, offer policies, customer unresolved guard, idempotency map, and transactional outbox manipulated atomically by **14 bundled Lua scripts** executed via preloaded `EVALSHA`.
- **DynamoDB Authoritative Durability (6 tables):**
  - `inventory_journal_batches` (`PK=lane_key`, `SK=epoch_seq`): Ordered immutable mutation batch journal (`TransactWriteItems`).
  - `inventory_lane_control` (`PK=lane_key`): Authoritative CAS lane lease (`owner_instance_id`, `owner_endpoint`, `epoch`, `state`, `version`, `lease_not_after`), checkpoints (`CP#...`), and certified snapshots (`SNAPSHOT#...`).
  - `inventory_reservations` (`PK=reservation_id`, GSI `performance-index` on `performance_id`): Durable reservation & operation idempotency records (`HELD`/`COMMITTED`/`RELEASED`/`REFUNDED`).
  - `inventory_outbox` (`PK=event_id`, GSI `status-created-index` on `status`/`created_at`): Deterministic post-journal integration outbox events.
  - `inventory_poison_staging` (`PK=lane_key`, `SK=poison_id`): Durable `ADR-002` staging for malformed envelopes, gaps, hash mismatches, and conflicting duplicates (no automatic SQS DLQ).
  - `inventory_escrow_transfers` (`PK=transfer_id`): Cross-lane escrow transfer coordinator records (`REQUESTED -> SOURCE_DEBITED -> IN_TRANSIT -> DESTINATION_CREDITED -> COMPLETED`).

## 3. Read Projection Store (`read-projection-service`)

- **MongoDB Replica Set:** Generation-fenced materialized catalog, campaign availability (`sum_lanes min(stock, quota)`), and private customer booking/ticket read views + durable `PUBLIC -> RESTRICTED` visibility tombstones.
- **Projection Redis + S3/CDN:** Isolated cache (`allkeys-lru`), SSE `Last-Event-ID` bounded cursor replay buffers, and versioned immutable public snapshot artifacts.
