# 05 — Critical Protocol Sequences & State Machines (ADR-01 through ADR-08)

## 1. ADR-01 / ADR-02 Synchronous Reservation Hot Path & SEAL Recovery

```mermaid
sequenceDiagram
    participant Client as ticketing-web
    participant GW as api-gateway
    participant INV as inventory-reservation-service
    participant R as Redis Cluster ({perf:P:lane:L})
    participant SQS as SQS FIFO (inventory-persistence.fifo)
    participant W as Persistence Worker + DynamoDB

    Client->>GW: POST /api/v1/reservations (Idempotency-Key, Bearer JWT)
    GW->>INV: Forward verified principal + Idempotency-Key
    INV->>R: Atomic Lua reserve (checks epoch, permit, C=G+sum(D)+H+S+X+T)
    R-->>INV: Logical decision (seq, deadline, provisional state)
    INV->>SQS: SendMessage(MUTATION_BATCH, GroupId=perf:lane, NO epoch suffix)
    alt SQS ACK received
        INV-->>Client: 201 HELD (reservationId, exact holdExpiresAt)
    else SQS timeout or unknown ACK (CV-04 / CV-16)
        INV-->>Client: 202 PROCESSING (operationId; client polls idempotently)
    end
    SQS->>W: Ordered delivery per perf:lane
    W->>W: Contiguous prefix commit to DynamoDB inventory_journal_batches + inventory_outbox (or inventory_poison_staging)
```

```mermaid
stateDiagram-v2
    [*] --> ACTIVE
    ACTIVE --> FENCING: Epoch increment / stale writer / failure
    FENCING --> SEALING: Emit same-group SEAL(oldEpoch) to SQS FIFO
    SEALING --> REBUILDING: Worker drains prefix up to SEAL(oldEpoch)
    REBUILDING --> VERIFYING: Rebuild clean Redis incarnation from DynamoDB inventory_journal_batches
    VERIFYING --> ACTIVE: Conservation verified (C=G+sum(D)+H+S+X+T) -> newEpoch
    VERIFYING --> QUARANTINED: Conservation mismatch or poison batch unresolved
    QUARANTINED --> SEALING: Operator audited remediation (Runbook 01/02)
```

## 2. ADR-05 Two-Step Provider-Independent Checkout & Safe Release

```mermaid
sequenceDiagram
    participant BKG as booking-service
    participant PAY as payment-integration-service
    participant EGR as payment-egress-gateway
    participant EXT as Provider (e.g. Stripe)
    participant INV as inventory-reservation-service

    BKG->>PAY: PrepareSession (frozen amount, currency, deadline)
    BKG->>PAY: InitiateAttempt (Tx1: verify OPEN gate, 1 unresolved attempt)
    Note over PAY,EXT: Remote calls strictly OUTSIDE TransactionRunner!
    PAY->>EGR: Step 1: Create PaymentIntent (confirm=false)
    EGR->>EXT: Allowlisted HTTPS POST /v1/payment_intents
    EXT-->>PAY: providerIntentId
    PAY->>PAY: Tx2: Durably bind providerIntentId (still verifying OPEN gate)
    alt Gate still OPEN
        PAY->>EGR: Step 2: Server-side Confirm PaymentIntent
        EGR->>EXT: POST /v1/payment_intents/{id}/confirm
        EXT-->>PAY: COLLECTED / PENDING / FAILED
    else Gate closed before Step 2
        PAY->>EGR: Cancel unbound PaymentIntent
    end
    alt All attempts definitively non-collectible AND gate CLOSED (CV-07/18/23)
        PAY->>BKG: SafeReleaseAuthorized (durable authorization ID)
        BKG->>INV: Release held stock
    else Attempt UNKNOWN / NOT_FOUND / Timeout
        Note over PAY: Hold retained! Reconcile boundedly; NEVER release on timeout/NOT_FOUND
    end
```

## 3. ADR-04 / ADR-06 / ADR-07 Performance Cancellation Barrier & ES256 Ticketing

```mermaid
sequenceDiagram
    participant ORG as Organizer
    participant CAT as event-catalog-service
    participant ADM as admission-service
    participant INV as inventory-reservation-service
    participant PAY as payment-integration-service
    participant TKT as ticketing-service
    participant CMP as sales-campaign-service
    participant BKG as booking-service

    ORG->>CAT: POST /api/v1/admin/performances/{performanceId}/cancel
    CAT->>CAT: Transition PUBLISHED -> CANCELLATION_PENDING (Tx + 5 Barrier Commands)
    par 5-Participant Barrier (CV-15)
        CAT->>ADM: Freeze waiting room & stop grants -> ACK
        CAT->>INV: Fence lanes & enumerate sealed reservations -> ACK + Enumeration
        CAT->>PAY: Close session gates & place tombstones -> ACK
        CAT->>TKT: Close performance gate & block pre-issuance -> ACK
        CAT->>CMP: Terminal close campaigns -> ACK
    end
    INV->>BKG: Sealed reservation enumeration (incl. unmaterialized holds)
    BKG->>PAY: SafeRelease unpaid / Idempotent Refund collected
    CAT->>CAT: All 5 ACKs recorded -> Transition CANCELLATION_PENDING -> CANCELLED
```

## 4. ADR-08 / O-11 Projection Privacy Barrier & Shadow Rebuild

```mermaid
stateDiagram-v2
    [*] --> PUBLIC_GEN_N
    PUBLIC_GEN_N --> RESTRICTED_TOMBSTONE: ApplyCampaignEvent(PUBLIC -> RESTRICTED)
    RESTRICTED_TOMBSTONE --> RESTRICTED_TOMBSTONE: Delayed PUBLIC event rejected by tombstone
    PUBLIC_GEN_N --> SHADOW_GEN_N_PLUS_1: Export source snapshot + replay concurrent privacy deltas
    SHADOW_GEN_N_PLUS_1 --> PUBLIC_GEN_N_PLUS_1: Atomic generation cutover (stale gen N rejected)
```
