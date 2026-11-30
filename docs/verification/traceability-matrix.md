# Master Verification & Requirement Traceability Matrix (P10 — LLD-009)

> **Evidence Honesty Policy (`LLD-009` / `GOV-001`):** This matrix distinguishes strictly between:
> 1. **Verified Locally (Executed):** Automated unit, concurrency, fault-protocol, ArchUnit, Checkstyle, SpotBugs, Spotless, Spring Boot HTTP/JPA integration tests (H2/PostgreSQL-compatibility + embedded HTTP/WireMock-style stubs), `ticketing-web` ESLint/TypeScript/Vitest/Vite build, and Docker Compose `V05` schema validation.
> 2. **Deferred to Live Docker Runtime (`V06`):** Live container probes and tests against physical PostgreSQL 17 (GiST exclusion indexes, Debezium WAL logical replication), 6-node Redis Cluster Lua execution & failover, Kafka KRaft, MongoDB replica set, and LocalStack SQS FIFO/DynamoDB — currently blocked solely because the local Docker daemon is stopped on this workstation.
> 3. **Deferred to Staging / Cloud / Sandbox Gate:** Live Stripe sandbox merchant execution (env-gated by `STRIPE_SECRET_KEY`), AWS ECS Terraform apply, multi-AZ failover drills, and sustained 100k k6 load benchmarks (`tests/load/`).

---

## 1. Release Readiness Classification

| Classification | Status | Scope & Blocking Boundaries |
|---|---|---|
| **Functional Codebase & Architecture Quality (`V01–V04, V07–V09`)** | **VERIFIED** | All 11 Java 21 services + `ticketing-web` compile, pass Spotless, Checkstyle (0), SpotBugs (0), ArchUnit pure-core/hexagonal/naming/transport rules, `TransactionRunner` boundary rules, and automated unit + HTTP integration suites. |
| **Local Compose Topology Validation (`V05`)** | **VERIFIED** | `infra/local/compose.yaml` across all 7 profiles (`inventory`, `admission`, `postgres`, `aws-local`, `streaming`, `projection`, `observability`) passes `docker compose config --quiet`. |
| **Local Containerized Live Runtime (`V06` + Real PG/Redis/Kafka/Mongo)** | **PENDING DOCKER DAEMON** | Start Docker Desktop / engine, run `pwsh tests/ops/verify-infra.ps1 -Gate V06`, and run PostgreSQL/Redis-Cluster/Kafka/Mongo integration profile. |
| **Provider Sandbox Integrated Release (`O-06`)** | **CONFIG-GATED** | `StripePaymentProviderAdapter` verified against local HTTP conformance harness (`StripeProviderConformanceTest` + `PaymentLifecycleIT`); live Stripe test-mode run requires user-supplied `STRIPE_SECRET_KEY` + `STRIPE_WEBHOOK_SECRET`. |
| **Production Cloud Release (`O-12`, `GOV-001`)** | **NOT YET DEPLOYED** | Terraform modules under `infra/terraform/` define target AWS ECS topology (`DEP-002`) without applying any cloud resources. Requires `V06`, staging soak/load (`tests/load/`), DR restore drill, and `GOV-001` approval. |

---

## 2. Correctness Decision Gates (`O-01` – `O-12`)

| Gate | Protocol / Guarantee | Implementation Evidence | Automated Test Evidence | Local / Runtime Status |
|---|---|---|---|---|
| **O-01** | ADR-01 immutable Lua decision + ordered SQS FIFO prefix ACK prior to `HELD` | `services/inventory-reservation-service` (`ReserveInventoryHandler`, `ReservationLuaEngine`, 11 bundled `.lua` scripts) | `InventoryProtocolAndFaultTest#loadsAllBundledRedisClusterLuaScripts`, `#cv04Cv16Cv17Adr01LostAckReturnsProcessingReplayKeepsOriginalDeadlineAndSealFailoverRebuildsSafely`, `InventoryFlowIT` | Protocol verified locally; real Redis Cluster/SQS FIFO runtime pending `V06`. |
| **O-02** | Leased ordered publisher + same-group `SEAL` + verified rebuild + poison staging (no auto-DLQ) | `services/inventory-reservation-service` (`InventoryPersistenceWorker`, `SealRecoveryCoordinator`, `DynamoInventoryLedgerPort`) | `InventoryProtocolAndFaultTest#cv04Cv16Cv17Adr01LostAckReturnsProcessingReplayKeepsOriginalDeadlineAndSealFailoverRebuildsSafely` | Protocol verified locally; physical Redis failover & AWS SQS/DynamoDB retention pending live env. |
| **O-03** | Stock conservation `C = G + sum(D) + H + S + X + T`, multi-category all-or-none, escrow transfer | `services/inventory-reservation-service`, `services/sales-campaign-service` | `InventoryProtocolAndFaultTest#cv01ConcurrentOversubscriptionZeroOversellAndStrictConservation`, `#cv02MultiCategoryAllOrNonePreventsPartialEncumbrance`, `#adr02CrossLaneEscrowTransferIsIdempotentAndConservesTotalCapacity` | Protocol & 32-thread concurrency verified locally; skew benchmark via `tests/load/reservation-500rps.js`. |
| **O-04** | Durable admission cohort freeze (`HMAC-SHA256`), non-renewable permits, CAS lane rebind, AIMD policy | `services/admission-service` (`FreezeCohortHandler`, `IssueGrantHandler`, `RebindPermitLaneHandler`, `AdaptiveCapacityPolicy`) | `AdmissionProtocolTest#benchmarksDeterministicHmacCohortRankingFor100kEntrantsWithoutRerank` (100k entrants ranked deterministically), `#aimdCapacityPolicyPausesOnStaleSignalsOrZeroStockAndResumesWithHysteresis`, `AdmissionFlowIT#cv03Cv13Cv14DurableFreezeIdempotentReconnectSafeCasRebindAndPauseResume` | Verified locally (including 100k cohort benchmark); PG + Admission Redis restart test pending `V06`. |
| **O-05** | Effective policy versioning, current eligibility enforcement, campaign activation/close barriers | `services/sales-campaign-service`, `services/event-catalog-service`, `services/identity-service` | `CampaignFlowIT`, `CampaignLifecycleIT#enforcesActivationBarriersAllocationGuardAndTerminalEarlyCloseCv05Cv06Cv20`, `CatalogLifecycleIT` | Verified locally. |
| **O-06** | Provider-independent payment registry + real env-gated `StripePaymentProviderAdapter` (iBanking optional/pending) | `services/payment-integration-service` (`StripePaymentProviderAdapter`, `PaymentProviderRegistry`, `InitiateAttemptHandler`, `RequestRefundHandler`), `services/payment-egress-gateway` | `ProviderRegistryTest`, `StripeProviderConformanceTest#executesTwoStepManualConfirmCancelRefundAndValidatesRawBodyHmacSignature`, `PaymentLifecycleIT`, `PaymentEgressGatewayIT` | Local HTTP conformance verified; live Stripe sandbox gated on user `STRIPE_SECRET_KEY`. |
| **O-07** | Irrevocable session closure tombstone, two-step manual confirm, safe release ONLY when all attempts definitively non-collectible | `services/payment-integration-service` (`PrepareSessionHandler`, `AuthorizeSafeReleaseHandler`, `ReconcileAttemptHandler`), `services/booking-service` | `PaymentDomainTest`, `PaymentIntegrationIT`, `PaymentLifecycleIT#enforcesTwoStepConfirmSafeReleaseNotFoundQuarantineAndIdempotentRefundsCv07Cv08Cv23Cv24`, `BookingFlowIT` | Verified locally. |
| **O-08** | Ordinary cancellation pre-cutoff acceptance barrier + 5-participant organizer cancellation barrier & sealed enumeration | `services/event-catalog-service`, `services/ticketing-service`, `services/booking-service` | `CatalogLifecycleIT#enforcesPublicationBarrierRescheduleAndFiveParticipantCancellationBarrierCv15`, `TicketingFlowIT`, `BookingFlowIT` | Verified locally. |
| **O-09** | Authoritative post-commit verified ES256 QR credential before `K`, `Cache-Control: no-store`, atomic single-use check-in | `services/ticketing-service` (`IssueEntitlementHandler`, `Es256QrCredentialSigner`, `GetTicketCredentialHandler`, `RedeemTicketHandler`) | `TicketingFlowIT#enforcesEs256IssuancePreIssuanceTombstoneNoStoreRetrievalAnd32ThreadSingleUseCheckIn` (32-thread race -> exactly 1 check-in) | Verified locally (H2); PG multi-replica lock check pending `V06`. |
| **O-10** | Synchronized OpenAPI (9 specs), gRPC Protobuf (8 protos), AsyncAPI 3.0 + envelope JSON schema, RS256/JWKS across all services | `contracts/http/openapi/*.yaml`, `contracts/grpc/proto/*/v1/*.proto`, `contracts/asyncapi/`, `services/api-gateway`, `ticketing-web/src/data/http/` | `ApiGatewayIT`, `IdentityFlowIT`, all service `*FlowIT` + `ticketing-web/src/data/http/api.test.ts` (23/23 Vitest tests) | Verified locally. |
| **O-11** | Generation-fenced public snapshots, `PUBLIC -> RESTRICTED` privacy tombstone, shadow rebuild + concurrent delta replay, Bearer-only SSE (`SEC-004`) | `services/read-projection-service` (`GenerationFencedPublicSnapshotStore`, `ExecuteShadowRebuildHandler`, `ProjectionAuthAndSseFilter`), `ticketing-web/src/data/http/sse.ts` | `ProjectionProtocolTest`, `ReadProjectionFlowIT#enforcesPrivacyBarrierAvailabilityFormulaShadowRebuildAndBearerOnlySseO11Sec004`, `ticketing-web/src/data/http/api.test.ts` | Verified locally; Mongo replica set & S3/CloudFront purge pending `V06`/staging. |
| **O-12** | Production IaC (`DEP-002`), `OBS-001` alerts/dashboards/runbooks, fault matrix, load benchmarks, formal diagrams | `infra/terraform/`, `infra/local/observability/`, `docs/runbooks/`, `tests/load/`, `docs/diagrams/` | `V05` Compose config PASS; Grafana JSON valid; `LifecycleIT` + `ObservabilityIT` PASS | IaC/observability/runbooks/load scripts delivered; live cloud deployment & load run pending staging/cloud gate. |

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
| `inventory-reservation-service` | PASS (`0`) | 25 | 3 | 0 violations / 0 bugs / PASS |
| `payment-egress-gateway` | PASS (`0`) | 16 | 1 | 0 violations / 0 bugs / PASS |
| `payment-integration-service` | PASS (`0`) | 20 | 2 | 0 violations / 0 bugs / PASS |
| `read-projection-service` | PASS (`0`) | 17 | 1 | 0 violations / 0 bugs / PASS |
| `sales-campaign-service` | PASS (`0`) | 18 | 2 | 0 violations / 0 bugs / PASS |
| `ticketing-service` | PASS (`0`) | 16 | 1 | 0 violations / 0 bugs / PASS |
| **Backend Total (11 Services)** | **11/11 PASS** | **201** | **16** | **217/217 PASS** |
| **`ticketing-web` (React/TS)** | **PASS (`0`)** | **23 Vitest** | — | **ESLint 0 / `tsc --noEmit` 0 / `vite build` PASS** |
| **Infra `V05` Compose Config** | **PASS (`0`)** | — | — | **All 7 local profiles valid** |
