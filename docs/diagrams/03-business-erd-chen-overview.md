# 03 — Business Conceptual ERD (Pure Domain Entities — No Technical Tables)

Per P11 documentation rules, this conceptual ERD depicts **business entities and relationships only**. Technical tables (transactional inbox/outbox, idempotency records, checkpoints, leases, poison staging) are deliberately excluded here and documented separately in [04-per-service-physical-erds.md](04-per-service-physical-erds.md).

```mermaid
erDiagram
    USER ||--o{ USER_ROLE : holds
    USER ||--o{ CUSTOMER_GROUP_MEMBER : belongs_to
    CUSTOMER_GROUP ||--o{ CUSTOMER_GROUP_MEMBER : groups

    VENUE ||--o{ PERFORMANCE : hosts
    EVENT ||--o{ PERFORMANCE : schedules
    PERFORMANCE ||--o{ TICKET_CATEGORY : defines

    PERFORMANCE ||--o{ SALES_CAMPAIGN : sold_by
    SALES_CAMPAIGN ||--o{ CAMPAIGN_OFFER : exposes
    TICKET_CATEGORY ||--o{ CAMPAIGN_OFFER : priced_in
    CUSTOMER_GROUP ||--o{ SALES_CAMPAIGN : qualifies_for

    SALES_CAMPAIGN ||--o{ WAITING_ROOM_ENTRY : queues
    USER ||--o{ WAITING_ROOM_ENTRY : joins
    WAITING_ROOM_ENTRY ||--o| ADMISSION_PERMIT : granted

    USER ||--o{ RESERVATION : holds
    SALES_CAMPAIGN ||--o{ RESERVATION : governs
    RESERVATION ||--|{ RESERVATION_ITEM : locks
    TICKET_CATEGORY ||--o{ RESERVATION_ITEM : allocates

    RESERVATION ||--|| BOOKING : materializes
    USER ||--o{ BOOKING : owns
    BOOKING ||--|{ BOOKING_LINE : freezes_terms
    BOOKING ||--o| PAYMENT_SESSION : collects_via
    PAYMENT_SESSION ||--o{ PAYMENT_ATTEMPT : executes
    PAYMENT_ATTEMPT ||--o{ PAYMENT_REFUND : refunds

    BOOKING ||--o| BOOKING_ENTITLEMENT : fulfills
    BOOKING_ENTITLEMENT ||--o{ TICKET : issues
    TICKET ||--o| TICKET_CHECK_IN : redeems_once
```
