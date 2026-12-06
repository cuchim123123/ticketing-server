# ADR-002 through ADR-010: Consolidated Architecture Decision Closure (v4.2)

- **Status:** Accepted design baseline (2026-11-30); runtime evidence gates (`O-01`–`O-12`) remain mandatory before production enablement.
- **Supersedes:** Conflicting older technical proposals (symmetric HMAC JWT across services, REST default for internal RPC, mandatory iBanking dependency, implicit repository-level `@Transactional` without explicit `TransactionRunner`).
- **Preserves:** All approved business invariants (`INV-001`–`INV-016`, `COR-001`–`COR-005`, `CV-01`–`CV-26`), `AR-001`–`AR-015`, and `ADR-001` (Payment Provider Independence).

## Decisions Recorded

1. **ADR-002 — Ordered Durable Handoff & Sealed-Epoch Recovery (`O-01`/`O-02`, `AR-001`):**
   - Redis Cluster + Lua remains the live allocation authority; SQS FIFO (`inventory-persistence.fifo`, stable `MessageGroupId = performanceId:laneId` across epochs) is the durable ordered handoff before `201 HELD`; DynamoDB is the asynchronous journal/state store and low-frequency lane-epoch control plane; Kafka is asynchronous.
   - Logical acceptance timestamp `t` and fixed `checkoutDeadline = t + D` are frozen inside the atomic Lua decision (`t < min(E, L, permitExp, authExp, leaseNotAfter)` and `t + D <= K`).
   - One ordered publisher per logical lane freezes immutable `MUTATION_BATCH` envelopes and sends a single `SendMessage` per batch, requiring positive ACK before sending batch `n+1`.
   - Controlled failover transitions `ACTIVE -> FENCING -> SEALING -> REBUILDING -> VERIFYING -> ACTIVE(newEpoch)` (or `QUARANTINED`), enqueuing `SEAL(lane, oldEpoch, sealId)` to the same FIFO group after conservative old-lease expiry, certifying contiguous prefix coverage, and rebuilding shadow state from certified DynamoDB checkpoint + journal. No automatic Redis replica promotion (`cluster-replica-no-failover yes`); no automatic DLQ removal on `inventory-persistence.fifo`.

2. **ADR-003 — Escrow Stock & Quota Sharding and Cross-Lane Transfers (`O-03`, `AR-002`):**
   - Stable lane assignment `hash(performanceId, customerId) % laneCount`; co-located `{performance:lane}` hash tag for stock rights (`G`, `D_offer`), offer quota caps, per-customer limits, unresolved guard, and permit binding.
   - Conservation invariant `C = G + sum(D_offer) + H + S + X + T`. Cross-lane transfers execute durable `REQUESTED -> SOURCE_DEBITED -> IN_TRANSIT -> DESTINATION_CREDITED -> COMPLETED` requiring durable debit proof before destination credit.

3. **ADR-004 — Durable Admission Ordering & Grant Binding (`O-04`):**
   - PostgreSQL `admission_db` is authoritative for waiting rooms, frozen cohorts (single CSPRNG seed + deterministic HMAC-SHA256 rank), queue entries, grants (2-min TTL, no renewal), and CAS bindings (`PREPARING -> INSTALLED -> ACTIVE`, rebind via `REVOKING` + `RevokeBinding` requiring `UNUSED_REVOKED`). Admission Redis is a dedicated accelerator only.

4. **ADR-005 — Effective Policy Revisions & Short Authorization Leases (`O-05`):**
   - Campaign/Catalog changes execute `PREPARED -> FENCED -> ACTIVE/CLOSED` barriers across authorities; prepared revisions never accept traffic early.
   - Identity issues short RS256-signed reservation-authorization leases (default max 15s) obtained off the hot path via Admission preflight/gRPC; revocation barriers expose `PENDING` until old leases provably expire or affected scopes are fenced.

5. **ADR-006 — Asymmetric RS256 Identity & JWKS (`AR-012`, `SEC-001`):**
   - Identity is the sole holder of the RSA private signing key; all other services and API Gateway verify RS256 tokens strictly using public keys / JWKS (`/.well-known/jwks.json`), enforcing `alg=RS256`, `iss`, `aud`, `nbf`, `exp`, and `kid`. Refresh tokens use opaque high-entropy values stored hashed with session-family reuse detection.

6. **ADR-007 — Provider-Neutral Payment Integration & Stripe Manual-Confirmation Candidate (`O-06`/`O-07`, extends `ADR-001`):**
   - Initial sandbox provider candidate is Stripe test-mode card-only PaymentIntents with manual confirmation (`confirm=false` create -> durable provider ID bind -> server-side confirm under locked open gate). iBanking remains optional.
   - `ClosePaymentInitiation` writes durable `CLOSED` tombstones even when no session exists and authorizes unpaid release only when all attempts are proven definitively non-collectible.

7. **ADR-008 — Authoritative Cancellation Barriers & Signed QR Entitlements (`O-08`/`O-09`):**
   - Ticketing owns ordinary cancellation acceptance (`BLOCKED` tombstone serialized under shared/exclusive performance gate lock strictly before `cancellationDeadline`) and ES256 signed compact QR credentials (`CREATED` vs post-commit verified `AVAILABLE` before `K`, authoritative no-store retrieval, online single-use redemption).
   - Catalog owns performance cancellation barriers (`CANCELLING -> CANCELLED`) and sealed reservation enumeration to Booking.

8. **ADR-009 — Contracts, Code Consistency & Unit of Work (`O-10`, `AR-009`, `AR-011`):**
   - Public REST/SSE via dedicated edge `api-gateway` (streaming bounded body reads, canonical URI routing, lock-free rate limiting, per-class upstream bulkheads, non-blocking Servlet AsyncContext SSE with bounded executor; Spring Cloud Gateway/WebFlux remains an optional future reactive scaling path); narrow synchronous internal RPC via compiled Protobuf gRPC (`contracts/grpc/proto/*`, zero `Struct`); targeted durable commands/replies via SQS FIFO; committed integration events via Kafka + PostgreSQL 17 filtered Debezium outbox (`WHERE (destination_type = 'KAFKA') WITH (publish = 'insert')`).
   - Pure domain and application layers; service-local `TransactionRunner` port + `SpringTransactionRunner` (`TransactionTemplate`) for atomic local transactions (aggregate + inbox + outbox + idempotency; zero remote calls inside DB transactions); dedicated `*ReadPort`/`*ReadDao` for queries.

9. **ADR-010 — Versioned Read Projection, S3 Privacy Barriers & Production Topology (`O-11`/`O-12`, `AR-007`, `AR-015`):**
   - MongoDB replica-set transactional views + dedicated Projection Redis + generation-fenced S3 `If-Match` public snapshots with tombstones on `PUBLIC -> RESTRICTED` + private authenticated SSE + gRPC snapshot+replay shadow rebuild.
   - Target AWS single-region multi-AZ ECS/RDS/ElastiCache/MSK/SQS/DynamoDB/MongoDB/CloudFront+WAF+OAC topology documented via Terraform IaC; cloud rollout requires explicit owner approval.
