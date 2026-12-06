# Runbook 01 — Inventory Lane Fencing & SEAL-Based Recovery (`ADR-002` / `ADR-003`)

## Trigger Conditions

- `InventoryConservationViolation` alert (`increase(ticketing_inventory_conservation_violations_total[5m]) > 0`)
- `InventoryLaneQuarantined` alert (`ticketing_inventory_lanes_quarantined > 0`)
- Redis Cluster shard failover/wipe or stale writer fencing breach on `{perf:<performanceId>:lane:<laneId>}`

## Non-Negotiable Safety Rules

1. **NEVER** rely on empty SQS depth, Redis `WAIT`, or `MAX(seq)` to declare recovery complete.
2. **NEVER** transition a lane to `ACTIVE` without an immutable same-group `SEAL(oldEpoch)` processed through `inventory-persistence.fifo` and deterministic journal rebuild verification.
3. **NEVER** manually seed or mutate Redis `{perf:P:lane:L}:*` hashes.

## Procedure

1. **Inspect Lane Lease & Checkpoint in DynamoDB (`inventory_lane_control`):**
   ```bash
   aws dynamodb get-item --table-name inventory_lane_control \
     --key '{"lane_key":{"S":"<performanceId>:<laneId>"}}' --consistent-read
   aws dynamodb get-item --table-name inventory_lane_control \
     --key '{"lane_key":{"S":"CP#<performanceId>:<laneId>#<epoch>"}}' --consistent-read
   ```
2. **Inspect Conservation Snapshot via Admin API:**
   ```bash
   curl -fsS -H "Authorization: Bearer $ADMIN_JWT" \
     "http://<inventory-host>:8081/api/v1/admin/inventory/performances/<performanceId>"
   ```
3. **Check `inventory_poison_staging` Before Recovery:**
   ```bash
   aws dynamodb query --table-name inventory_poison_staging \
     --key-condition-expression "lane_key = :lk" \
     --expression-attribute-values '{":lk":{"S":"<performanceId>:<laneId>"}}'
   ```
   If non-empty, resolve via [Runbook 02](02-handoff-poison-staging-and-redrive.md) first.
4. **Trigger `RecoverLane` via `inventory-recovery.fifo` (`FENCING -> SEALING -> REBUILDING -> VERIFYING -> ACTIVE(oldEpoch+1)`):**
   ```bash
   aws sqs send-message \
     --queue-url "$INVENTORY_RECOVERY_FIFO_URL" \
     --message-group-id "<performanceId>:<laneId>" \
     --message-deduplication-id "recover-<performanceId>-<laneId>-$(date +%s)" \
     --message-body '{"messageType":"RecoverLane","performanceId":"<performanceId>","laneId":<laneId>}'
   ```
   `RecoverLaneHandler` fences Redis + DynamoDB lease, enqueues `SEAL(oldEpoch)` on `inventory-persistence.fifo` with the exact same `MessageGroupId`, drains & applies contiguous journal batches from `inventory_journal_batches`, reconstructs full state onto a clean Redis shard pinned to `newEpoch`, verifies `C = G + sum(D) + H + S + X + T`, and activates `ACTIVE(newEpoch)`.
5. **Confirm Post-Recovery Health:**
   Verify `state == ACTIVE`, `epoch == oldEpoch + 1`, `conserved == true`, and `ticketing_inventory_lanes_quarantined == 0`.
