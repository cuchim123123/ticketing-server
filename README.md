# Ticketing Server (Enterprise General-Admission Flash-Sale Platform)

Independently buildable Java 21 / Spring Boot 3.5.16 microservices monorepo implementing the finalized **v4.2 architecture (`ADR-01`–`ADR-08`, `ADR-001`)** with strict DDD, Clean Architecture, Hexagonal Architecture, CQRS, explicit service-local `TransactionRunner` boundaries, and automated architecture/static-analysis gates.

## Implemented Services (11 Microservices)

| Service | Port / Mgmt / gRPC | Bounded Context | Authoritative Store | Key Implemented Capabilities |
| --- | --- | --- | --- | --- |
| `services/api-gateway/` | `8080` / `9080` / — | Edge Gateway | Stateless (JWKS cache) | Public REST/SSE/webhook routing, zero-buffering incremental SSE streaming, CORS, RS256 verification, forged identity header stripping, raw webhook body preservation, internal route denial |
| `services/inventory-reservation-service/` | `8081` / `9081` / `9181` | Inventory & Reservation | Redis Cluster + SQS FIFO + DynamoDB | 11 bundled Redis Cluster Lua scripts (`{perf:P:lane:L}`), per-lane serialized ordered SQS FIFO handoff (`201 HELD` / `202 PROCESSING`, NO auto-DLQ), DynamoDB 6-table journal/outbox/poison staging, active-lane lease heartbeat, same-group `SEAL` epoch recovery, strict `C = G + sum(D) + H + S + X + T`, cross-lane escrow transfers (`CV-01/02/04/05/06/16/17/20`) |
| `services/identity-service/` | `8082` / `9082` / `9182` | Identity & Access | PostgreSQL (`identity_db`) | Sole RS256 private-key signer + JWKS (`/.well-known/jwks.json`), BCrypt credentials, refresh-token family rotation & reuse revocation, RBAC vs customer groups, `eligibility_version`, inbox/outbox + Debezium CDC |
| `services/event-catalog-service/` | `8083` / `9083` / `9183` | Event Catalog | PostgreSQL (`catalog_db`) | Venues (IANA timezone, half-open schedule non-overlap), events, performances, ticket categories, publication barrier, reschedule, 5-participant cancellation barrier (`CV-15`), `ValidateCatalogTarget` gRPC/DAO |
| `services/sales-campaign-service/` | `8084` / `9084` / `9184` | Sales Campaign | PostgreSQL (`campaign_db`) | Generic configurable campaigns (`CR-001`), explicit offers, server-side visibility without leaking group IDs, `GENERAL`/`DEDICATED` sourcing, gRPC catalog target validation, activation barriers, terminal early close & uncommitted stock reclaim (`CV-05/06/20`) |
| `services/payment-integration-service/` | `8085` / `9085` / `9185` | Payment Integration | PostgreSQL (`payment_db`) | Provider-independent (`ADR-001`; iBanking optional/pending), two-step manual confirmation (`confirm=false` -> bind -> confirm outside DB tx via `payment-egress-gateway`), real env-gated `StripePaymentProviderAdapter`, raw-body HMAC signature verification, safe-release authorization (`CV-07/08/18/19/23`), idempotent refunds bound to original provider (`CV-24`), periodic `UNKNOWN` reconciler |
| `services/admission-service/` | `8086` / `9086` / `9186` | Admission & Waiting Room | PostgreSQL (`admission_db`) + Admission Redis | Durable cohort freeze (CSPRNG + `HMAC-SHA256`, 100k entrant benchmark), Redis acceleration with transparent PG rebuild, idempotent reconnect, non-renewable permits, single active binding CAS rebind via Inventory gRPC, AIMD adaptive capacity policy with stale-signal fail-safe & zero-stock pause (`CV-03/13/14`) |
| `services/booking-service/` | `8087` / `9087` / `9187` | Booking Saga | PostgreSQL (`booking_db`) | Automated SQS-driven booking materialization & saga orchestration, frozen commercial terms, orthogonal `BookingStatus`/`PaymentStatus`/`FulfillmentStatus`, unpaid cancellation intent preservation (`CV-25`), safe-release check, no-show non-refundability (`CV-21/22`) |
| `services/ticketing-service/` | `8088` / `9088` / `9188` | Ticketing & Check-In | PostgreSQL (`ticketing_db`) | ES256 (P-256) QR credentials signed outside DB tx, pre-issuance `BLOCKED` tombstones (`CV-10/25/26`), post-commit retrievability verification before `K`, `Cache-Control: no-store, private` retrieval (`SEC-003`), atomic single-use online check-in (`CV-11`, 32-thread race verified) |
| `services/read-projection-service/` | `8089` / `9089` / — | Read Projection & Realtime SSE | MongoDB rs0 + Projection Redis + S3/CDN | Live Kafka consumer, MongoDB persistence, exact per-offer availability (`sum_lanes min(stock, quota)`), generation-fenced S3+Redis snapshots, `PUBLIC -> RESTRICTED` privacy tombstone barrier (`O-11`), shadow-generation rebuild with concurrent delta replay, cross-instance Redis Pub/Sub Bearer-only SSE rejecting `?token=` (`SEC-004`) |
| `services/payment-egress-gateway/` | `8090` / `9090` / — | Payment Egress Proxy | Stateless | Destination host allowlist, HTTPS enforcement, SSRF loopback/private-IP blocking, bounded timeouts for outbound provider adapter traffic (`SEC-002`) |

## Contracts, Diagrams, Operations & Verification

- **Architecture Decision Records:** [`ADR-001`](docs/adr/ADR-001-payment-provider-independence.md), [`ADR-002–010`](docs/adr/ADR-002-010-final-architecture-closure.md)
- **Executable Wire Contracts:**
  - HTTP OpenAPI 3.1 (9 specs): `contracts/http/openapi/`
  - Internal gRPC Protobuf (8 contracts): `contracts/grpc/proto/`
  - AsyncAPI 3.0 & Envelope Schema: `contracts/asyncapi/`
- **Reconciled Formal Diagrams (Mermaid):** `docs/diagrams/` (`01` Container Topology, `02` Communication Matrix, `03` Pure Business ERD, `04` Physical Schemas, `05` Protocol Sequences & State Machines)
- **Verification & Load Testing:**
  - Full FR/IA/BP/INV/COR/CV Traceability Matrix: [`docs/verification/traceability-matrix.md`](docs/verification/traceability-matrix.md)
  - k6 Flash-Sale / Reservation / Checkout Benchmark Suite: `tests/load/`
- **Infrastructure, Observability & Runbooks:**
  - Local Docker Compose (7 profiles) + `OBS-001` Prometheus alerts & Grafana dashboards: `infra/local/`
  - Production AWS ECS Terraform IaC (target topology, NOT deployed): `infra/terraform/`
  - Operational Runbooks (`01`–`06`): `docs/runbooks/`

## Verification Commands

Install Eclipse Temurin JDK 21 (matching `.java-version`) and set `JAVA_HOME`.

```powershell
# Run full quality & architecture verification across all 11 services
pwsh -NoProfile -File scripts/verify.ps1

# Verify a single service or Docker Compose schema (V05) / live local stack probes (V06)
pwsh -NoProfile -File scripts/verify.ps1 -Service services/inventory-reservation-service
pwsh -NoProfile -File scripts/verify.ps1 -Gate V05
pwsh -NoProfile -File scripts/verify.ps1 -Gate V06
```

Inside any service directory, run `.\mvnw.cmd clean verify` (Windows) or `./mvnw clean verify` (Linux/macOS).

## Architecture Enforcement (`AR-011`, `AR-012`)

Every service enforces feature-first packages (`modules/<feature>/`), pure Java `domain/` and `application/` layers (zero Spring, JPA, Hibernate, JDBC, `@Transactional`, SDKs, arrays, or ambient `Instant.now()`/`UUID.randomUUID()`), explicit service-local `TransactionRunner` + `SpringTransactionRunner` boundaries, dedicated `*ReadPort`/`*ReadDao` queries, `-Xlint:all -Werror`, Spotless, Checkstyle `10.26.1`, SpotBugs `4.9.3.0`, and ArchUnit rules.
