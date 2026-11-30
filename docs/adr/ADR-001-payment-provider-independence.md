# ADR-001 — Payment Provider Independence

| Field | Value |
|---|---|
| Decision ID | ADR-001 |
| Status | APPROVED / BASELINED |
| Date | 2026-11-29 |
| Authority | Project owner architectural revision |
| Affects | `PRD-005`, `PRD-007`, `REQ-001` (`FR-036`–`FR-041`), `REQ-002` (`BP-029`–`BP-038`), `REQ-003` (`INV-008`, `INV-012`, `INV-013`, `INV-016`, `COR-003`, `COR-005`), `LLD-004`, `LLD-005`, `LLD-006`, `O-06`, `O-07` |

## 1. Context

Earlier working proposals and requirements documents referenced `iBanking` as the sole external payment provider, including provider-specific webhook routes (`/api/v1/webhooks/ibanking`) and adapter naming assumptions (`IBankingPaymentAdapter`) and treated iBanking's merchant API implementation as a blocking prerequisite for the broader platform.

The project owner has established that the Ticketing Platform must be **payment-provider-agnostic**. `iBanking` is an optional secondary provider that may be replaced or removed entirely. Future providers may include Stripe, ZaloPay, MoMo, or other payment gateways with differing idempotency windows, cancellation/expiry semantics, webhook authentication formats, capture modes, and finality guarantees.

## 2. Decision

1. **Provider-neutral core semantics:** All Payment Integration domain models, Booking Saga workflows, database schemas, integration commands/events, and public HTTP APIs must use provider-neutral concepts (`providerCode`, `merchantReference`, `providerReference`, `providerEventId`, `PaymentProviderCapabilities`, `PaymentCollectionOutcome`). No provider-specific names, statuses, error codes, or assumptions may appear in `domain/`, `application/`, `booking_db`, or public contracts.
2. **Explicit hexagonal ports & capability-aware selection:**
   - Core Payment Integration defines provider-neutral outbound ports (`PaymentProviderPort`, `PaymentProviderRegistry`, `WebhookSignatureVerifierPort`) and a typed `PaymentProviderCapabilities` descriptor (declaring each provider's verified support for idempotent creation, pre-collection cancellation finality, status lookup semantics, full refund finality, and webhook authenticity).
   - Provider-specific HTTP clients, DTOs, HMAC/signature verification, and status translation live strictly inside isolated Anti-Corruption Layer (ACL) adapters under `infrastructure/providers/<provider>/`.
   - Adding, replacing, disabling, or removing a provider requires zero changes to Booking, Inventory, Admission, or Ticketing business logic.
3. **Immutable provider binding on active/historical financial work:**
   - Every `PaymentAttempt`, `PaymentEvidence`, `RefundOperation`, and `ProviderWebhookInbox` record persists its explicit `providerCode`.
   - Disabling or removing a provider for new initiations must preserve reconciliation, status lookup, webhook processing, and refund resolution for existing attempts previously routed to that provider.
   - Never blindly switch providers for a booking while any prior payment attempt remains unresolved (`REGISTERED`, `DISPATCHING`, `PENDING`, `UNKNOWN`). A fresh attempt on an alternative enabled provider is only permitted when checkout authorization is still open and every prior attempt is definitively proven non-collectible (`INV-008`, `INV-012`).
4. **Provider-parameterized integration contracts:**
   - Supersede `LLD-006`'s illustrative `POST /api/v1/webhooks/ibanking` with provider-neutral `POST /api/v1/webhooks/payments/{providerCode}`.
   - Persist `provider_code` on `payment_attempts`, `payment_evidence`, `refund_operations`, `provider_webhook_inbox`, and `payment_quarantine` (reconciling `LLD-004`).
   - Do not assume uniform provider guarantees: a provider adapter may only emit `DEFINITIVELY_NON_COLLECTIBLE` or `COLLECTED` when backed by verified provider-specific contract evidence; otherwise outcomes remain `UNKNOWN` and inventory stays encumbered (`BP-032`–`BP-034`, `COR-003`).
5. **Decoupling from `iBanking`:**
   - Keep `iBanking` untouched and optional. Do not modify the `iBanking` repository or block unrelated Ticketing Platform services (`Identity & Access`, `Event Catalog`, `Sales Campaign`, foundation, or provider-neutral Payment Integration core) on iBanking's `ADR-0011` merchant API timeline.
   - Never fabricate successful payment outcomes or weaken safe-release invariants to bypass unavailable live providers.

## 3. Consequences

- **Unblocked progress:** Foundation, Identity & Access, Event Catalog, Sales Campaign, and provider-neutral Payment Integration core/contracts/schemas can progress independently of `iBanking`.
- **Reclassified blocker (`O-06`):** `O-06` is narrowed from a platform-wide iBanking prerequisite to a **per-provider conformance gate**: no individual provider adapter (Stripe, ZaloPay, MoMo, or optional iBanking) may be enabled for live production settlement or safe-release authorization until that provider's specific contract conformance tests (`CV-07`–`09`, `CV-18`–`19`, `CV-23`–`24`) pass.
- **Documentation & diagram alignment:** Future `LLD-008`, `LLD-009`, and `DIA-001`–`DIA-013` diagrams must depict an external `Payment Provider (Pluggable: Stripe / ZaloPay / MoMo / optional iBanking)` behind the Payment Integration ACL rather than a hardcoded iBanking dependency.
