# 01 — System Container & Runtime Topology (Implemented v4.2)

This diagram reflects the **actual implemented 11-service architecture** in `ticketing-server` and the `ticketing-web` frontend.

```mermaid
flowchart TD
    Browser["ticketing-web SPA (React + TypeScript)"]
    CDN["Edge CDN + WAF + Private S3 Snapshots (DEP-002)"]
    GW["api-gateway :8080 (RS256 Verify, Header Strip, Raw Webhook Preserve)"]

    INV["inventory-reservation-service :8081 / gRPC :9181 (Escrow Hot Path + SEAL Recovery)"]
    ID["identity-service :8082 / gRPC :9182 (RS256 Sole Signer + JWKS)"]
    CAT["event-catalog-service :8083 / gRPC :9183 (Venues, Events, Performances, 5-Barrier Cancel)"]
    CMP["sales-campaign-service :8084 / gRPC :9184 (Campaigns, Offers, Activation/Close)"]
    PAY["payment-integration-service :8085 / gRPC :9185 (Provider-Neutral + Stripe Adapter)"]
    ADM["admission-service :8086 / gRPC :9186 (Waiting Room, HMAC Freeze, AIMD, Permits)"]
    BKG["booking-service :8087 / gRPC :9187 (Booking Saga + Frozen Terms)"]
    TKT["ticketing-service :8088 / gRPC :9188 (ES256 QR Credentials + Atomic Check-In)"]
    PRJ["read-projection-service :8089 (Snapshots, Shadow Rebuild, Bearer-Only SSE)"]
    EGR["payment-egress-gateway :8090 (Allowlisted HTTPS Proxy + SSRF Guard)"]

    PG["PostgreSQL 17 (7 Isolated Logical DBs + Outbox CDC)"]
    RINV["Redis Cluster 3x2 (Inventory Escrow, noeviction, Controlled Promotion)"]
    RADM["Admission Redis (noeviction, Rebuildable from admission_db)"]
    RPRJ["Projection Redis (allkeys-lru + SSE PubSub)"]
    SQS["SQS FIFO Queues (inventory-persistence.fifo: NO auto-DLQ)"]
    DDB["DynamoDB (6 tables: journal_batches, lane_control, reservations, outbox, poison_staging, escrow_transfers)"]
    KAFKA["Kafka + Debezium Connect (Integration Events)"]
    MONGO["MongoDB Replica Set (Materialized Read Models)"]
    EXT["External Payment Providers (e.g. Stripe API — Env-Gated)"]

    Browser --> CDN
    Browser -->|"REST / Bearer-only SSE"| GW
    CDN -->|"Dynamic Origin"| GW

    GW --> ID
    GW --> CAT
    GW --> CMP
    GW --> INV
    GW --> ADM
    GW --> PAY
    GW --> BKG
    GW --> TKT
    GW --> PRJ

    ID --> PG
    CAT --> PG
    CMP --> PG
    ADM --> PG
    ADM --> RADM
    BKG --> PG
    PAY --> PG
    TKT --> PG

    INV -->|"Lua {perf:P:lane:L}"| RINV
    INV -->|"Sync Ordered Handoff"| SQS
    SQS -->|"Async Worker"| DDB
    DDB --> KAFKA

    PG -->|"Debezium Outbox CDC"| KAFKA
    KAFKA --> PRJ
    PRJ --> MONGO
    PRJ --> RPRJ
    PRJ -->|"Generation-Fenced Snapshots"| CDN

    PAY -->|"Outbound Provider Calls"| EGR
    EGR -->|"TLS Allowlist"| EXT
    EXT -->|"Raw-Body Signed Webhooks"| GW
```

## Service Port & Storage Registry

| Service | HTTP Port | Mgmt Port | gRPC Port | Primary Authoritative Store |
|---|---|---|---|---|
| `api-gateway` | `8080` | `9080` | — | Stateless (bounded JWKS cache) |
| `inventory-reservation-service` | `8081` | `9081` | `9181` | Redis Cluster + SQS FIFO + DynamoDB |
| `identity-service` | `8082` | `9082` | `9182` | PostgreSQL `identity_db` |
| `event-catalog-service` | `8083` | `9083` | `9183` | PostgreSQL `catalog_db` |
| `sales-campaign-service` | `8084` | `9084` | `9184` | PostgreSQL `campaign_db` |
| `payment-integration-service` | `8085` | `9085` | `9185` | PostgreSQL `payment_db` |
| `admission-service` | `8086` | `9086` | `9186` | PostgreSQL `admission_db` + Admission Redis |
| `booking-service` | `8087` | `9087` | `9187` | PostgreSQL `booking_db` |
| `ticketing-service` | `8088` | `9088` | `9188` | PostgreSQL `ticketing_db` |
| `read-projection-service` | `8089` | `9089` | — | MongoDB rs0 + Projection Redis + S3/CDN |
| `payment-egress-gateway` | `8090` | `9090` | — | Stateless allowlisted egress proxy |
