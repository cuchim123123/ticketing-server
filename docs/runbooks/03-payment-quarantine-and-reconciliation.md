# Runbook 03 — Payment Quarantine, Unknown Outcome Reconciliation & Safe Release (ADR-05)

## Trigger Conditions

- `PaymentUnknownOutcomePastDeadline` alert (`UNKNOWN` attempt > 5 minutes past reservation deadline)
- `PaymentQuarantinedConflict` alert (mismatched amount/currency/merchant reference `CV-09`, or verified collection after terminal release `CV-23`)
- External payment provider outage or `payment-egress-gateway` elevated error rate

## Non-Negotiable Safety Rules

1. **NEVER** authorize stock release on provider timeout, HTTP 5xx, `NOT_FOUND`, or elapsed hold age (`CV-07/08/18/23`).
2. **NEVER** switch an unresolved payment attempt to another provider (`ADR-001` provider identity binding).
3. **NEVER** resurrect already-released inventory if a late verified collection arrives (`CV-23`); quarantine and issue a full idempotent refund on the original provider.

## Procedure

### A. Unknown Payment Past Deadline
1. Verify `payment-egress-gateway` health and provider status page (e.g., Stripe API status).
2. Confirm the booking payment session gate is `CLOSED` (or closure tombstone exists) so no new attempts can start.
3. Run bounded reconciliation (`POST /api/v1/payments/attempts/{attemptId}/reconcile`) against the **bound provider**.
   - If provider returns definitive `COLLECTED`: transition attempt monotonically to `SUCCEEDED`; Booking Saga commits held stock if hold is still active and before cutoff `K`, OR triggers exceptional refund if hold was already closed/past `K` (`CV-21/22/23`).
   - If provider returns definitive `CANCELLED` / `FAILED` (non-collectible): once ALL attempts on the session are definitively non-collectible and gate is `CLOSED`, `AuthorizeSafeRelease` issues durable release authorization to Inventory.
   - If provider still returns `UNKNOWN` / `NOT_FOUND` / outage: retain hold and keep reconciling until definitive evidence arrives.

### B. Quarantined Conflict (`CV-09` / `CV-23`)
1. Inspect `payment_db` attempt record, raw webhook verification digest, and provider transaction ID (never log raw PAN/secret material).
2. Confirm actual settled amount & currency in provider dashboard.
3. For unexpected post-release collection (`CV-23`): execute `POST /api/v1/payments/refunds` referencing the original `attemptId` and deterministic idempotency key so exactly one refund executes on the original collecting provider.
4. For mismatched webhook payload (`CV-09`): preserve quarantined evidence, verify signature source, and escalate to security if replay/tampering is suspected.
