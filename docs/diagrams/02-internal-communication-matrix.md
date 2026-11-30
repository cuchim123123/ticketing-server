# 02 — Authoritative Internal & Edge Communication Matrix (ADR-08)

Per `ADR-08`, the platform strictly separates transport responsibilities:
- **Public REST & Authenticated Bearer-Only SSE:** `ticketing-web` -> `api-gateway` (rejects `?token=` query params on SSE per `SEC-004`).
- **Internal Synchronous Queries / Reference Validation:** gRPC / Protobuf (`contracts/grpc/proto/*/v1/*.proto`).
- **Targeted Durable Commands & Replies:** SQS FIFO queues (`MessageGroupId` ordering; `inventory-persistence.fifo` has **no automatic DLQ**).
- **Fact Broadcast / Read Model Projection:** Kafka topics via explicit transactional Outbox (PostgreSQL Debezium CDC / DynamoDB outbox).

```mermaid
flowchart LR
    subgraph SyncGRPC["Internal Synchronous gRPC (contracts/grpc/proto)"]
        direction TB
        G1["sales-campaign -> event-catalog (ValidateCatalogTarget)"]
        G2["sales-campaign / admission -> identity (ResolveEligibility)"]
        G3["inventory -> admission (ValidateAndBindPermit)"]
        G4["read-projection -> catalog / campaign / inventory (ExportSnapshot)"]
    end

    subgraph SqsCommands["Targeted Durable SQS FIFO Commands"]
        direction TB
        S1["inventory hot path -> inventory-persistence.fifo (MUTATION_BATCH / SEAL, NO auto-DLQ)"]
        S2["event-catalog -> 5 participants (CancellationBarrierCommand)"]
        S3["sales-campaign -> inventory / admission (Activate / Close / Reclaim)"]
        S4["booking -> payment / inventory / ticketing (Saga Prepare / Commit / SafeRelease / Issue)"]
    end

    subgraph KafkaEvents["Kafka Integration Events (contracts/asyncapi)"]
        direction TB
        K1["catalog.events.v1 (Event / Performance / Visibility / Cancellation)"]
        K2["campaign.events.v1 (Campaign / Offer Policy / Close)"]
        K3["inventory.events.v1 (Held / Committed / Released / Availability)"]
        K4["booking.events.v1 (Booking / Payment / Fulfillment Transitions)"]
        K5["ticketing.events.v1 (Entitlement Available / Blocked / Redeemed)"]
    end
```

## Contract Inventory

| Layer | Contract Files | Authority |
|---|---|---|
| Public & Service HTTP OpenAPI | `contracts/http/openapi/{identity,event-catalog,sales-campaign,inventory-reservation,admission,booking,payment-integration,ticketing,read-projection}-service.v1.yaml` | 9 OpenAPI 3.1 specifications |
| Internal gRPC Protobuf | `contracts/grpc/proto/{identity,catalog,campaign,inventory,admission,booking,payment,ticketing}/v1/*.proto` | 8 Protobuf v3 contracts |
| Messaging AsyncAPI & Envelope | `contracts/asyncapi/ticketing-messaging.v1.yaml`, `contracts/asyncapi/schemas/message-envelope.v1.json` | Standard W3C trace, causation/correlation, versioned envelope |
