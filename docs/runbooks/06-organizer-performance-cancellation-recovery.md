# Runbook 06 — Organizer Performance Cancellation & 5-Participant Barrier Recovery (ADR-04 / CV-15)

## Trigger Conditions

- Organizer initiates performance cancellation (`POST /api/v1/performances/{performanceId}/cancel`) and one or more of the 5 required barrier participants (`ADMISSION`, `INVENTORY`, `PAYMENT`, `TICKETING`, `CAMPAIGN`) fails to acknowledge within SLA.
- Unmaterialized or in-flight reservations require enumeration and safe financial resolution.

## Architectural Context

Per `ADR-04` and `CV-15`, a performance transitions `PUBLISHED -> CANCELLING` (never directly to `CANCELLED`) until ALL 5 barrier acknowledgements are recorded in `event-catalog-service`:
1. `ADMISSION`: freezes waiting room and stops issuing new grants.
2. `INVENTORY`: fences all lanes for `performanceId`, stops new holds, and returns the **sealed enumeration** of every accepted reservation (including unmaterialized commitments not yet observed by Booking).
3. `PAYMENT`: closes payment session gates and places cancellation tombstones blocking new checkout initiation.
4. `TICKETING`: closes the performance check-in gate and blocks pre-issuance / active entitlements.
5. `CAMPAIGN`: closes all active/scheduled sales campaigns targeting the performance.

## Procedure

1. **Inspect Barrier Status:**
   - Query `event-catalog-service` performance status and `catalog_cancellation_barriers` table to identify which of the 5 participants has not ACKed.
2. **Re-Drive Stuck Participant Command:**
   - Check the corresponding workflow SQS FIFO queue and DLQ (`admission-commands`, `inventory-persistence`, `payment-commands`, `ticketing-commands`, `campaign-lifecycle`).
   - Verify outbox relay health in `event-catalog-service` and replay the idempotent cancellation barrier command to the missing participant.
3. **Verify Sealed Reservation Enumeration (`INVENTORY -> BOOKING`):**
   - Confirm `INVENTORY` returned the complete sealed reservation ID list for `performanceId` and forwarded it to `booking-service`.
   - For every enumerated reservation:
     - Unpaid holds: close session gate, verify all payment attempts non-collectible, authorize safe release.
     - Collected bookings: initiate full idempotent refund on original collecting provider (`payment-integration-service`) and ensure `ticketing-service` blocks/revokes entitlements.
4. **Confirm Terminal Transition (`CANCELLING -> CANCELLED`):**
   - Once all 5 participants record ACK via `RecordCancellationBarrierAck`, confirm `event-catalog-service` atomically transitions the performance to `CANCELLED` and emits the final cancellation event for projection/notifications.
