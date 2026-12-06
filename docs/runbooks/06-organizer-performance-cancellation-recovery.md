# Runbook 06 — Organizer Performance Cancellation & 5-Participant Barrier Recovery (`ADR-008` / `CV-15`)

## Trigger Conditions

- Organizer initiates `POST /api/v1/admin/performances/{performanceId}/cancel` and performance remains in `CANCELLATION_PENDING` past SLA (`> 60s`), or paid bookings remain in `CANCELLATION_PENDING` / `REFUND_PENDING`.

## Architectural Context

Organizer cancellation executes a **5-participant barrier** (`ADMISSION`, `INVENTORY`, `PAYMENT`, `TICKETING`, `CAMPAIGN`) persisted in `catalog_db.cancellation_barriers` (row-locked `FOR UPDATE` on `performances` to eliminate lost-completion races). `INVENTORY` fences/seals all performance lanes and returns authoritative `sealedReservationIds` in its `CancellationBarrierAck`. Once all 5 participants acknowledge, `event-catalog-service` transitions the performance to `CANCELLED` and dispatches `StartOrganizerCancellationRefunds` to `booking-commands.fifo`.

## Procedure

1. **Inspect Barrier Completion State in `catalog_db`:**
   ```sql
   SELECT id, status, version FROM performances WHERE id = '<performanceId>';
   SELECT participant, status, acked_at, sealed_reservation_ids
     FROM cancellation_barriers WHERE performance_id = '<performanceId>' ORDER BY participant;
   ```
2. **Inspect Pending Outbox / Queues for Any Missing Participant:**
   ```sql
   -- Run on the missing participant's DB (admission_db / campaign_db / payment_db / ticketing_db):
   SELECT id, event_type, destination_type, topic_or_queue, status, attempt_count, next_attempt_at
     FROM outbox_events WHERE status != 'PUBLISHED' ORDER BY occurred_at ASC LIMIT 25;
   ```
3. **Inspect Booking Refund Convergence in `booking_db`:**
   ```sql
   SELECT status, payment_status, fulfillment_status, count(*)
     FROM bookings WHERE performance_id = '<performanceId>'
     GROUP BY status, payment_status, fulfillment_status;
   ```
4. **Re-Drive Stuck Participant Barrier ACK (Only After Confirming Participant Action Completed):**
   ```bash
   curl -fsS -X POST -H "Authorization: Bearer $INTERNAL_JWT" \
     -H "Content-Type: application/json" \
     -d '{"messageId":"<uuid>","participant":"<ADMISSION|INVENTORY|PAYMENT|TICKETING|CAMPAIGN>","sealedReservationIds":[]}' \
     "http://<catalog-host>:8083/api/v1/internal/performances/<performanceId>/cancellation-barrier-ack"
   ```
5. **Confirm Zero Residual Active Tickets or Holds:**
   Verify in `ticketing_db` that `SELECT count(*) FROM tickets WHERE performance_id='<performanceId>' AND status='UNUSED'` equals `0`, and in `booking_db` that all paid bookings converged to `REFUNDED` and unpaid bookings to `UNPAID_CLOSED`.
