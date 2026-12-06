# Runbook 03 — Payment Quarantine, Unknown Outcome Reconciliation & Safe Release (`ADR-007`)

## Trigger Conditions

- `PaymentQuarantinedCountNonZero` (`increase(ticketing_payment_quarantined_total[5m]) > 0`)
- `PaymentUnknownPastDeadline` (`ticketing_payment_unknown_attempts_past_deadline_seconds > 300`)

## Non-Negotiable Safety Rules

1. **NEVER** authorize safe inventory release while any payment attempt is `REGISTERED`, `DISPATCHING`, `PENDING`, `UNKNOWN`, or collectible at the provider (`402` / `payment_failed` without explicit provider `POST /cancel` finality).
2. **NEVER** resurrect released inventory on a late verified collection; quarantine the booking and issue an idempotent full refund on the original collected provider.

## Procedure

1. **List Quarantined Sessions via Admin API:**
   ```bash
   curl -fsS -H "Authorization: Bearer $ADMIN_JWT" \
     "http://<payment-host>:8085/api/v1/admin/payment-resolutions"
   ```
2. **Inspect Payment Session & Closure Tombstones in `payment_db`:**
   ```sql
   SELECT id, booking_id, status, initiation_gate_closed, active_attempt_id, version
     FROM payment_sessions WHERE booking_id = '<bookingId>';
   SELECT id, attempt_number, provider_code, provider_reference, status, definitively_non_collectible
     FROM payment_attempts WHERE payment_session_id = '<sessionId>' ORDER BY attempt_number;
   SELECT * FROM payment_closure_tombstones WHERE booking_id = '<bookingId>';
   SELECT * FROM release_authorizations WHERE booking_id = '<bookingId>';
   ```
3. **Trigger Authoritative Provider Reconciliation (through `payment-egress-gateway`):**
   ```bash
   curl -fsS -X POST -H "Authorization: Bearer $INTERNAL_JWT" \
     -H "Content-Type: application/json" \
     -d '{"operationId":"<uuid>"}' \
     "http://<payment-host>:8085/api/v1/internal/bookings/<bookingId>/reconcile"
   ```
4. **If Late Collection Confirmed After Release Authorization (Quarantined):**
   Trigger an idempotent full refund using the original `operationId`:
   ```bash
   curl -fsS -X POST -H "Authorization: Bearer $INTERNAL_JWT" \
     -H "Content-Type: application/json" \
     -d '{"operationId":"<uuid>","reason":"LATE_COLLECTION_QUARANTINE_REFUND"}' \
     "http://<payment-host>:8085/api/v1/internal/bookings/<bookingId>/refunds"
   ```
5. **If All Attempts Definitively Non-Collectible (Explicitly Canceled at Provider):**
   Close initiation gate and issue durable `ReleaseAuthorization`:
   ```bash
   curl -fsS -X POST -H "Authorization: Bearer $INTERNAL_JWT" \
     -H "Content-Type: application/json" -d '{"reason":"OPERATOR_CLOSURE"}' \
     "http://<payment-host>:8085/api/v1/internal/payment-sessions/<bookingId>/close-initiation-gate"
   curl -fsS -X POST -H "Authorization: Bearer $INTERNAL_JWT" \
     -H "Content-Type: application/json" -d '{"operationId":"<uuid>"}' \
     "http://<payment-host>:8085/api/v1/internal/bookings/<bookingId>/release-authorization"
   ```
