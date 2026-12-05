# Master Verification & Requirement Traceability Matrix (P10 — LLD-009)

> **Evidence Honesty Policy (`LLD-009` / `GOV-001`):** This matrix distinguishes strictly between:
> 1. **Verified Locally (Isolated + Build Gates):** Automated unit, concurrency, fault-protocol, ArchUnit, Checkstyle (`0`), SpotBugs (`0`), Spotless, Spring Boot HTTP/JPA integration tests (`@Profile("test")`), `ticketing-web` ESLint/TypeScript/Vitest/Vite build, and Docker Compose `V05` schema validation.
> 2. **Verified Live Locally (19 Docker Containers + 11 Real Services + 7 Debezium CDC Connectors + k6):** Real multi-service distributed E2E (`8/8` PASS), fault injection (`FLUSHALL` Admission Redis rebuild, `kill -9` `booking-service` recovery, `docker pause` Redis Cluster node), real `ticketing-web` (`VITE_USE_MOCKS=false`) live E2E, and all 3 real `grafana/k6:0.55.0` load suites (`72,377` HTTP requests, `0` 5xx errors). Full measured tables, saturation analysis, and resource telemetry are recorded in [`live-runtime-evidence.md`](live-runtime-evidence.md).
> 3. **Deferred to Staging / Cloud / Sandbox Gate:** Live Stripe sandbox merchant execution (env-gated by `STRIPE_SECRET_KEY`; local live runs used `local-stripe-sim.py` behind real `payment-egress-gateway:8090`), optional iBanking integration (pending per `ADR-001`), AWS ECS Terraform apply, multi-AZ failover drills, and full-scale (`SCALE_FACTOR=1.0`, 100k/60s) cloud load benchmarks.

---

## 1. Release Readiness Classification

| Classification | Status | Scope & Blocking Boundaries |
|---|---|---|
| **Functional Codebase & Architecture Quality (`V01–V04, V07–V09`)** | **VERIFIED** | All 11 Java 21 services + `ticketing-web` compile, pass Spotless, Checkstyle (0), SpotBugs (0), ArchUnit pure-core/hexagonal/naming/transport rules, `TransactionRunner` boundary rules, and automated unit + HTTP integration suites. |
| **Local Compose Topology Validation (`V05`)** | **VERIFIED** | `infra/local/compose.yaml` across all 7 profiles (`inventory`, `admission`, `postgres`, `aws-local`, `streaming`, `projection`, `observability`) passes `docker compose config --quiet`. |
| **Local Live Distributed Runtime (`V06` + Real Stores + Debezium CDC + `ticketing-web` + k6)** | **VERIFIED (SINGLE-HOST WSL2)** | 19 Docker containers + 11 real services (`@Profile("!test")`, zero silent in-memory fallback) + 8 Netty gRPC servers + 7/7 Debezium CDC connectors `RUNNING`; `8/8` live distributed E2E + fault-injection scenarios PASS; `ticketing-web` live E2E (`VITE_USE_MOCKS=false`) PASS; all 3 k6 suites executed (`72,377` reqs, `0` 5xx, exact conservation, `0` DynamoDB poison). See [`live-runtime-evidence.md`](live-runtime-evidence.md). |
| **Provider Sandbox Integrated Release (`O-06`)** | **CONFIG-GATED** | `StripePaymentProviderAdapter` verified against local HTTP conformance harness + live `payment-egress-gateway:8090 -> local-stripe-sim.py`; live Stripe test-mode run requires user-supplied `STRIPE_SECRET_KEY` + `STRIPE_WEBHOOK_SECRET`. |
| **Production Cloud Release (`O-12`, `GOV-001`)** | **NOT YET DEPLOYED** | Terraform modules under `infra/terraform/` define target AWS ECS topology (`DEP-002`) without applying any cloud resources ($0 cloud spend). Requires multi-AZ staging soak/load (`SCALE_FACTOR=1.0`), DR restore drill, and `GOV-001` approval. |

---

## 2. Correctness Decision Gates (`O-01` – `O-12`)

| Gate | Protocol / Guarantee | Implementation Evidence | Automated Test Evidence | Local / Runtime Status |
|---|---|---|---|---|
| **O-01** | ADR-01 immutable Lua decision + transactional Redis outbox + ordered group-commit SQS FIFO prefix ACK prior to `HELD` | `services/inventory-reservation-service` (`ReserveInventoryHandler`, `RedisClusterLuaLaneEngine`, `OrderedLaneMutationPublisher`, `AwsSqsFifoHandoffQueueAdapter`, 14 bundled `.lua` scripts via `EVALSHA`) | `InventoryAuditDefectRegressionTest`, `InventoryProtocolAndFaultTest`, `InventoryProtocolFaultMatrixTest`, `InventoryFlowIT`, `RealInfraInventoryVerificationIT`, `RealInfraHotSkuBenchmarkIT` | **VERIFIED LIVE (PASS 1 REMEDIATED)** (6-node Redis Cluster + SQS FIFO + DynamoDB; bounded group commit, contiguous-prefix ACK, `0` poison, `journalAppliedSeq == sequence`). |
| **O-02** | Atomic conditional lease ownership + ordered publisher + same-group `SEAL` + durable-journal deterministic rebuild & verification + poison staging (no auto-DLQ) | `services/inventory-reservation-service` (`LeaseOwnershipCoordinator`, `DynamoDbLeaseStore`, `DynamoDbJournalTransactionApplier`, `ProcessHandoffHandler`, `RecoverLaneHandler`, `DeterministicLaneStateReconstructor`, `RedisLaneRebuilder`, `InventoryRuntimeWorkers`) | `InventoryAuditDefectRegressionTest`, `InventoryProtocolAndFaultTest`, `InventoryProtocolFaultMatrixTest`, `InventoryRecoveryAndConservationPropertyTest`, `RealInfraInventoryVerificationIT`, Live 2-OS-JVM Fencing Verification | **VERIFIED LIVE (PASS 1 REMEDIATED)** (atomic `TransactWriteItems`, conditional CAS leases, real 2-JVM fencing, real Redis wipe recovery in `150.46 ms`; multi-AZ Redis failover pending staging). |
| **O-03** | Stock conservation `C = G + sum(D) + H + S + X + T`, multi-category all-or-none, repeated/shared-source basket aggregation, campaign & performance-wide customer limits, escrow transfer | `services/inventory-reservation-service` (`BasketDemandPolicy`, `ReserveInventoryHandler`, `TransferEscrowHandler`, `reserve.lua`), `services/sales-campaign-service` | `InventoryAuditDefectRegressionTest`, `InventoryProtocolAndFaultTest`, `InventoryRecoveryAndConservationPropertyTest` (300-step randomized invariant verifier), `RealInfraInventoryVerificationIT`, `RealInfraHotSkuBenchmarkIT` | **VERIFIED LIVE (PASS 1 REMEDIATED)** (real 6-node Redis Cluster exact conservation across repeated offers, shared sources, cross-campaign limits, and `1,480/1,480` concurrent fresh holds). |
| **O-04** | Durable admission cohort freeze (`HMAC-SHA256`), non-renewable permits, CAS lane rebind, AIMD policy | `services/admission-service` (`FreezeCohortHandler`, `IssueGrantHandler`, `RebindPermitLaneHandler`, `AdaptiveCapacityPolicy`, `RedisAdmissionAccelerationStore`, `GrpcInventoryGrantClient`) | `AdmissionProtocolTest` (100k cohort benchmark), `AdmissionFlowIT`, Live E2E Scenario `03` (real `FLUSHALL` PG rebuild), k6 `flash-sale-100k.js` | **VERIFIED LIVE** (real PG 17 + Admission Redis + `FLUSHALL` rebuild + gRPC binding client). |
| **O-05** | Effective policy versioning, current eligibility enforcement, campaign activation/close barriers | `services/sales-campaign-service`, `services/event-catalog-service`, `services/identity-service` | `CampaignFlowIT`, `CampaignLifecycleIT`, `CatalogLifecycleIT`, Live E2E Scenarios `02/03` | **VERIFIED LIVE** (automated SQS FIFO activation/close barriers + gRPC catalog validation). |
| **O-06** | Provider-independent payment registry + real env-gated `StripePaymentProviderAdapter` (iBanking optional/pending) | `services/payment-integration-service` (`StripePaymentProviderAdapter`, `PaymentProviderRegistry`, `InitiateAttemptHandler`, `RequestRefundHandler`), `services/payment-egress-gateway` | `ProviderRegistryTest`, `StripeProviderConformanceTest`, `PaymentLifecycleIT`, `PaymentEgressGatewayIT`, Live E2E Scenarios `04/06/08`, k6 `checkout-100rps.js` | **VERIFIED LIVE (LOCAL SIM)** via real `payment-egress-gateway:8090 -> local-stripe-sim.py`; live Stripe sandbox gated on `STRIPE_SECRET_KEY`. |
| **O-07** | Irrevocable session closure tombstone, two-step manual confirm, safe release ONLY when all attempts definitively non-collectible | `services/payment-integration-service`, `services/booking-service` | `PaymentDomainTest`, `PaymentIntegrationIT`, `PaymentLifecycleIT`, `BookingFlowIT`, Live E2E Scenarios `04/06/08` | **VERIFIED LIVE** (two-step confirm, `404` unknown retention, explicit cancel -> `ReleaseAuthorization` -> `UNPAID_CLOSED`). |
| **O-08** | Ordinary cancellation pre-cutoff acceptance barrier + 5-participant organizer cancellation barrier & sealed enumeration | `services/event-catalog-service`, `services/ticketing-service`, `services/booking-service` | `CatalogLifecycleIT`, `TicketingFlowIT`, `BookingFlowIT`, Live E2E Scenarios `07/08` | **VERIFIED LIVE** (real 5-participant SQS FIFO cancellation barrier across `ADMISSION`/`INVENTORY`/`PAYMENT`/`TICKETING`/`CAMPAIGN`). |
| **O-09** | Authoritative post-commit verified ES256 QR credential before `K`, `Cache-Control: no-store`, atomic single-use check-in | `services/ticketing-service` (`IssueEntitlementHandler`, `Es256QrCredentialSigner`, `GetTicketCredentialHandler`, `RedeemTicketHandler`) | `TicketingFlowIT`, Live E2E Scenario `04` (32-thread live race on PG 17 -> 1 admitted / 31 `ALREADY_USED`), `ticketing-web/tests/live-backend.test.ts` | **VERIFIED LIVE** (real PostgreSQL 17 atomic single-use redemption + `Cache-Control: no-store`). |
| **O-10** | Synchronized OpenAPI (9 specs), gRPC Protobuf (8 protos), AsyncAPI 3.0 + envelope JSON schema, RS256/JWKS across all services | `contracts/http/openapi/*.yaml`, `contracts/grpc/proto/*/v1/*.proto`, `contracts/asyncapi/`, `services/api-gateway`, `ticketing-web/src/data/http/` | `ApiGatewayIT`, `IdentityFlowIT`, Live E2E Scenarios `01–08`, `ticketing-web/tests/live-backend.test.ts`, 23/23 Vitest tests | **VERIFIED LIVE** (8 Netty gRPC servers + live `ticketing-web` `VITE_USE_MOCKS=false` E2E PASS). |
| **O-11** | Generation-fenced public snapshots, `PUBLIC -> RESTRICTED` privacy tombstone, shadow rebuild + concurrent delta replay, Bearer-only SSE (`SEC-004`) | `services/read-projection-service` (`MongoGenerationProjectionStore`, `S3AndRedisPublicSnapshotStore`, `RedisPubSubRealtimeBroker`, `ProjectionKafkaConsumerWorker`), `ticketing-web/src/data/http/sse.ts` | `ProjectionProtocolTest`, `ReadProjectionFlowIT`, Live E2E Scenarios `04/07` (real MongoDB rs0, S3 snapshots, Redis Pub/Sub incremental SSE through `api-gateway`), `ticketing-web/tests/live-backend.test.ts` | **VERIFIED LIVE** (real MongoDB rs0 + LocalStack S3 + Projection Redis Pub/Sub + zero-buffering SSE; CloudFront purge pending cloud deploy). |
| **O-12** | Production IaC (`DEP-002`), `OBS-001` alerts/dashboards/runbooks, fault matrix, load benchmarks, formal diagrams | `infra/terraform/`, `infra/local/observability/`, `docs/runbooks/`, `tests/load/`, `docs/diagrams/`, `docs/verification/live-runtime-evidence.md` | `V05` Compose config PASS; 7/7 Debezium CDC connectors `RUNNING`; all 3 k6 suites executed (`72,377` reqs, `0` 5xx) | **VERIFIED LIVE LOCALLY** (single-host WSL2 saturation measured); AWS cloud apply & full `SCALE_FACTOR=1.0` staging soak pending `GOV-001`. |

---

## 3. Mandatory Correctness Verification Cases (`CV-01` – `CV-26`)

| Case | Scenario | Exact Automated Test Evidence | Status |
|---|---|---|---|
| **CV-01** | Concurrent oversubscription & overlapping campaigns; capacity/caps never negative | `InventoryProtocolAndFaultTest#cv01ConcurrentOversubscriptionZeroOversellAndStrictConservation` | PASS (Local) |
| **CV-02** | Multi-category partial failure; atomic all-or-none rollback | `InventoryProtocolAndFaultTest#cv02MultiCategoryAllOrNonePreventsPartialEncumbrance` | PASS (Local) |
| **CV-03** | Same customer race, permit replay rejection, one-unresolved guard & limits | `AdmissionFlowIT#cv03Cv13Cv14DurableFreezeIdempotentReconnectSafeCasRebindAndPauseResume` + `InventoryProtocolAndFaultTest#cv01...` | PASS (Local) |
| **CV-04** | Crash/lost ACK around acceptance; `202 PROCESSING` + idempotent recovery | `InventoryProtocolAndFaultTest#cv04Cv16Cv17Adr01LostAckReturnsProcessingReplayKeepsOriginalDeadlineAndSealFailoverRebuildsSafely` | PASS (Local) |
| **CV-05** | Campaign close / permit expiry racing acceptance; accepted holds survive | `InventoryProtocolAndFaultTest#cv05Cv06Cv20DedicatedAllocationCloseReclaimCutoffAndCommitReleaseExclusivity` + `CampaignLifecycleIT` | PASS (Local) |
| **CV-06** | Dedicated reallocation/early close during reserve; exact conservation & release source | `InventoryProtocolAndFaultTest#cv05Cv06Cv20...` + `CampaignLifecycleIT#enforcesActivationBarriersAllocationGuardAndTerminalEarlyCloseCv05Cv06Cv20` | PASS (Local) |
| **CV-07** | Payment initiation vs closure tombstone / safe release; no collection after release | `PaymentIntegrationIT` + `PaymentLifecycleIT#enforcesTwoStepConfirmSafeReleaseNotFoundQuarantineAndIdempotentRefundsCv07Cv08Cv23Cv24` | PASS (Local) |
| **CV-08** | Lost provider response (`NOT_FOUND` -> later verified success); hold preserved | `PaymentLifecycleIT#enforcesTwoStepConfirmSafeReleaseNotFoundQuarantineAndIdempotentRefundsCv07Cv08Cv23Cv24` | PASS (Local) |
| **CV-09** | Duplicate / stale / mismatched financial signal -> monotonic / quarantined | `PaymentDomainTest` + `PaymentLifecycleIT` + `StripeProviderConformanceTest` | PASS (Local) |
| **CV-10** | Pre-issuance `BLOCKED` tombstone prevents delayed entitlement issuance | `TicketingFlowIT#enforcesEs256IssuancePreIssuanceTombstoneNoStoreRetrievalAnd32ThreadSingleUseCheckIn` | PASS (Local) |
| **CV-11** | Concurrent same-ticket scans -> strictly at most 1 redemption | `TicketingFlowIT#enforcesEs256IssuancePreIssuanceTombstoneNoStoreRetrievalAnd32ThreadSingleUseCheckIn` (32 threads) | PASS (Local) |
| **CV-12** | Duplicate refund idempotency & eligible restoration vs closed allocation retirement | `PaymentLifecycleIT` + `InventoryProtocolAndFaultTest#cv05Cv06Cv20...` | PASS (Local) |
| **CV-13** | Restart/reconnect during durable cohort freeze; zero rerank or replay | `AdmissionProtocolTest#benchmarksDeterministicHmacCohortRankingFor100kEntrantsWithoutRerank` + `AdmissionFlowIT` | PASS (Local) |
| **CV-14** | Temporary zero-stock hold pauses admission without terminal campaign close; resumes on release | `AdmissionProtocolTest#aimdCapacityPolicyPausesOnStaleSignalsOrZeroStockAndResumesWithHysteresis` + `AdmissionFlowIT` | PASS (Local) |
| **CV-15** | Organizer cancels performance during active sales/payment/issuance; 5-participant barrier + sealed enumeration | `CatalogLifecycleIT#enforcesPublicationBarrierRescheduleAndFiveParticipantCancellationBarrierCv15` + `TicketingFlowIT` | PASS (Local) |
| **CV-16** | Lost acceptance ACK; retry past deadline returns original deadline without new hold | `InventoryProtocolAndFaultTest#cv04Cv16Cv17...` | PASS (Local) |
| **CV-17** | Crash/failover between provisional Lua and durable SQS/DynamoDB; `SEAL` rebuild preserves accepted prefix | `InventoryProtocolAndFaultTest#cv04Cv16Cv17...` | PASS (Local) |
| **CV-18** | Provider cancel vs delayed execute; `NOT_FOUND` never authorizes release | `PaymentLifecycleIT` + `StripeProviderConformanceTest` | PASS (Local) |
| **CV-19** | Verified collection monotonic; stale failure/new attempt rejected | `PaymentDomainTest#enforcesSingleUnresolvedAttemptAndBlocksProviderSwitchingUntilResolved` + `PaymentLifecycleIT` | PASS (Local) |
| **CV-20** | Last-sellable boundary fits cutoff `K`; accepted hold survives campaign close | `InventoryProtocolAndFaultTest#cv05Cv06Cv20...` + `CampaignLifecycleIT` | PASS (Local) |
| **CV-21** | Usable credential before `K` vs no-show non-refundability | `BookingFlowIT#enforcesBookingSagaSafeReleaseLateCollectionWithdrawalCv25AndNoShowPolicyCv21Cv22` + `TicketingFlowIT` | PASS (Local) |
| **CV-22** | Provider outage past `K` -> late collection triggers exceptional refund, never late valid ticket | `BookingFlowIT` + `TicketingFlowIT` | PASS (Local) |
| **CV-23** | Unexpected verified collection after terminal release -> quarantine + refund, zero stock resurrection | `PaymentDomainTest#preservesCollectedProviderForRefundsEnforcesCapabilitiesAndQuarantinesLateCollection` + `PaymentLifecycleIT` + `BookingFlowIT` | PASS (Local) |
| **CV-24** | Refund timeout/retry/late confirmation -> stable identity & single financial effect | `PaymentLifecycleIT#enforcesTwoStepConfirmSafeReleaseNotFoundQuarantineAndIdempotentRefundsCv07Cv08Cv23Cv24` | PASS (Local) |
| **CV-25** | Valid prior unpaid cancellation intent honored when delayed payment later settles | `BookingFlowIT#enforcesBookingSagaSafeReleaseLateCollectionWithdrawalCv25AndNoShowPolicyCv21Cv22` + `TicketingFlowIT` | PASS (Local) |
| **CV-26** | Refund/late issue crossing check-in opening irreversibly blocks entitlement | `TicketingFlowIT#enforcesEs256IssuancePreIssuanceTombstoneNoStoreRetrievalAnd32ThreadSingleUseCheckIn` | PASS (Local) |

---

## 4. Invariants (`INV-001` – `INV-016`, `COR-001` – `COR-005`)

| Invariant Range | Core Guarantee | Authoritative Service(s) | Verified By |
|---|---|---|---|
| `INV-001` – `INV-004`, `INV-006`, `INV-007`, `INV-009`, `INV-010` | Capacity conservation (`C = G + sum(D) + H + S + X + T`), non-negative stock/quotas, all-or-none multi-category reservation, dedicated allocation isolation & transfer debit-before-credit | `inventory-reservation-service`, `sales-campaign-service`, `event-catalog-service` | `InventoryProtocolAndFaultTest`, `InventoryFlowIT`, `CampaignLifecycleIT` |
| `INV-005` | Current RBAC/customer-group eligibility & effective campaign policy enforcement without leaking private group IDs | `identity-service`, `sales-campaign-service`, `admission-service` | `IdentityFlowIT`, `CampaignFlowIT`, `AdmissionFlowIT` |
| `INV-008`, `INV-013` | Safe release authorization (closed gate + all attempts definitively non-collectible) & verified provider-backed collection monotonicity | `payment-integration-service`, `booking-service` | `PaymentDomainTest`, `PaymentLifecycleIT`, `BookingFlowIT`, `StripeProviderConformanceTest` |
| `INV-011` | Durable waiting-room rank stability, single active binding CAS, bounded grants, no queue bypass | `admission-service`, `inventory-reservation-service` | `AdmissionProtocolTest`, `AdmissionFlowIT` |
| `INV-012` | One unresolved reservation/payment attempt per customer/booking & stable idempotency | `inventory-reservation-service`, `payment-integration-service`, `booking-service` | `InventoryProtocolAndFaultTest`, `PaymentDomainTest`, `BookingFlowIT` |
| `INV-014` – `INV-016` | Exact ticket cardinality, authoritative ES256 QR verification & atomic single-use check-in, idempotent refunds & safe restoration/retirement | `ticketing-service`, `payment-integration-service`, `booking-service` | `TicketingFlowIT`, `PaymentLifecycleIT`, `BookingFlowIT` |
| `COR-001` – `COR-005` | Durable acceptance prefix before `HELD`, single authoritative owner per state, protected recovery/backpressure, cutoff `K` fit, usable credential before `K` | All core transactional services | `InventoryProtocolAndFaultTest`, `CampaignLifecycleIT`, `BookingFlowIT`, `TicketingFlowIT` |

---

## 5. Functional, Inventory Allocation & Business Policy Coverage (`FR-001–073`, `IA-001–018`, `BP-001–052`)

| Requirement / Policy Group | Scope | Implementing Services & Frontend | Executed Test Coverage |
|---|---|---|---|
| `FR-001` – `FR-004`, `BP-001` – `BP-005` | Identity registration, RS256/JWKS auth, refresh-token family rotation & reuse revocation, RBAC vs customer groups | `identity-service`, `api-gateway`, `ticketing-web` (`src/data/http/api.ts`) | `UserDomainTest`, `CustomerGroupDomainTest`, `IdentityFlowIT`, `ApiGatewayIT`, `ticketing-web/src/data/http/api.test.ts` |
| `FR-005` – `FR-010`, `BP-006` – `BP-014` | Venues (IANA timezone + half-open schedule non-overlap), Events, Performances, Ticket Categories, Publish/Reschedule/Cancel | `event-catalog-service`, `read-projection-service`, `ticketing-web` | `VenueDomainTest`, `EventDomainTest`, `PerformancePolicyDomainTest`, `CatalogFlowIT`, `CatalogLifecycleIT`, `ReadProjectionFlowIT` |
| `FR-011` – `FR-017`, `FR-070` – `FR-073`, `IA-001` – `IA-010`, `BP-015` – `BP-024` | Generic sales campaigns, explicit offers, eligibility groups, shared general vs dedicated allocations, quota caps, overlapping campaigns, activation & terminal early closure | `sales-campaign-service`, `inventory-reservation-service`, `ticketing-web` | `SalesCampaignDomainTest`, `CampaignFlowIT`, `CampaignLifecycleIT`, `InventoryProtocolAndFaultTest` |
| `FR-018` – `FR-025`, `FR-060` – `FR-063`, `BP-025` – `BP-031` | Waiting room FIFO/randomized HMAC pre-queue freeze, reconnect, AIMD adaptive budget, signed permits, CAS lane binding, pause/resume | `admission-service`, `inventory-reservation-service`, `ticketing-web` | `AdmissionProtocolTest`, `AdmissionFlowIT` |
| `FR-026` – `FR-034`, `FR-056` – `FR-059`, `FR-064` – `FR-069`, `IA-011` – `IA-018`, `BP-032` – `BP-039` | Per-offer availability (`sum_lanes min(stock, quota)`), atomic multi-category reservation, customer limits, hold deadlines, safe release, escrow transfers, near-realtime updates | `inventory-reservation-service`, `read-projection-service`, `booking-service`, `ticketing-web` | `InventoryProtocolAndFaultTest`, `InventoryFlowIT`, `ProjectionProtocolTest`, `ReadProjectionFlowIT`, `ticketing-web/src/data/http/api.test.ts` |
| `FR-035` – `FR-043`, `BP-040` – `BP-047` | Booking Saga, frozen terms, provider-independent payment (`ADR-001`), two-step confirmation, reconciliation, unknown-outcome retention, cancellation & idempotent refunds | `booking-service`, `payment-integration-service`, `payment-egress-gateway`, `ticketing-web` | `BookingFlowIT`, `PaymentDomainTest`, `ProviderRegistryTest`, `StripeProviderConformanceTest`, `PaymentIntegrationIT`, `PaymentLifecycleIT`, `PaymentEgressGatewayIT` |
| `FR-044` – `FR-049`, `BP-048` – `BP-052` | Exact ticket cardinality, ES256 QR credential signing & rotation, `no-store` retrieval, atomic single-use online check-in, pre-issuance revocation | `ticketing-service`, `ticketing-web` | `TicketingFlowIT`, `ticketing-web/src/data/http/api.test.ts`, `ticketing-web/src/data/mock/api.test.ts` |
| `FR-050` – `FR-055` | Organizer monitoring views, allocation/campaign/queue/commitment visibility, audited cancellation/rebuild/redrive operations | `event-catalog-service`, `sales-campaign-service`, `inventory-reservation-service`, `read-projection-service`, `ticketing-web`, `docs/runbooks/` | `CatalogLifecycleIT`, `CampaignLifecycleIT`, `InventoryFlowIT`, `ReadProjectionFlowIT`, `ticketing-web/src/data/mock/api.test.ts` |

---

## 6. Architecture, Hexagonal Purity & Quality Gates Across All 11 Services

Every one of the 11 services under `services/` enforces automated build gates via `mvnw spotless:apply clean verify` (`V01–V04, V07–V09`):
- **Spotless (`google-java-format`)**: 0 formatting violations.
- **Compiler (`-Xlint:all -Werror`)**: 0 warnings.
- **Checkstyle & SpotBugs**: 0 findings across every service.
- **ArchUnit (`ArchitectureTest`, `NamingFixtureTest`, `RuleFixtureTest`, `TransportFixtureTest`)**:
  - Zero Spring/JPA/Hibernate/JDBC/SDK/network/array dependencies inside `domain/`, `application/`, and `sharedkernel/`.
  - Explicit service-local `TransactionRunner` (`SpringTransactionRunner`) in every relational service; zero `@Transactional` annotations in domain/application/JPA repositories.
  - Dedicated `*ReadPort` + `*ReadDao` queries without loading domain aggregates.
  - Strict acyclic module graph and role-based package/class naming.

### Executed Final Multi-Service Verification Summary (JDK `21.0.13.1+2-LTS`)

| Service | `clean verify` | Surefire | Failsafe | Spotless / Checkstyle / SpotBugs / ArchUnit |
|---|---:|---:|---:|---|
| `admission-service` | PASS (`0`) | 18 | 1 | 0 violations / 0 bugs / PASS |
| `api-gateway` | PASS (`0`) | 16 | 1 | 0 violations / 0 bugs / PASS |
| `booking-service` | PASS (`0`) | 16 | 1 | 0 violations / 0 bugs / PASS |
| `event-catalog-service` | PASS (`0`) | 20 | 2 | 0 violations / 0 bugs / PASS |
| `identity-service` | PASS (`0`) | 19 | 1 | 0 violations / 0 bugs / PASS |
| `inventory-reservation-service` | PASS (`0`) | 45 | 3 offline (+3 live-infra opt-in) | 0 violations / 0 bugs / PASS (155 prod files `<= 450` lines; protocol & concurrency ArchUnit gates) |
| `payment-egress-gateway` | PASS (`0`) | 16 | 1 | 0 violations / 0 bugs / PASS |
| `payment-integration-service` | PASS (`0`) | 20 | 2 | 0 violations / 0 bugs / PASS |
| `read-projection-service` | PASS (`0`) | 17 | 1 | 0 violations / 0 bugs / PASS |
| `sales-campaign-service` | PASS (`0`) | 18 | 2 | 0 violations / 0 bugs / PASS |
| `ticketing-service` | PASS (`0`) | 16 | 1 | 0 violations / 0 bugs / PASS |
| **Backend Total (11 Services)** | **11/11 PASS** | **221** | **16 (+3 live-infra opt-in)** | **237/237 offline + 3/3 live-infra PASS** |
| **`ticketing-web` (React/TS)** | **PASS (`0`)** | **23 Vitest + 1 Live E2E** | — | **ESLint 0 / `tsc --noEmit` 0 / `vite build` (`VITE_USE_MOCKS=false`) PASS** |
| **Infra `V05` + Live 19-Container Stack (`V06`)** | **PASS (`0`)** | **8/8 Live E2E + Faults** | **7/7 Debezium CDC** | **All 3 k6 suites executed (`72,377` reqs, `0` 5xx); see [`live-runtime-evidence.md`](live-runtime-evidence.md)** |
