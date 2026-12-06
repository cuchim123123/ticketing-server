# Runbook 02 — Handoff Poison Staging & Controlled Redrive (`ADR-002`)

## Trigger Conditions

- `InventoryPoisonStagingNonZero` (`ticketing_inventory_poison_staging_records > 0`)
- `InventoryPendingHandoffAgeHigh` (`ticketing_inventory_pending_handoff_oldest_seconds > 30`) with `ticketing_inventory_sequence_gap_count > 0`

## Architectural Context

`inventory-persistence.fifo` has **no automatic SQS Dead-Letter Queue (`redrive_policy`)**. Auto-DLQ removal would let later messages in the same `MessageGroupId = performanceId:laneId` skip ahead and corrupt contiguous prefix ordering. Unprocessable envelopes, hash mismatches, gaps, and conflicting duplicates are staged durably with full raw payload + broker metadata in DynamoDB `inventory_poison_staging`, and the lane is transitioned to `QUARANTINED` before message deletion.

## Procedure

1. **Inspect Staged Poison Records (`inventory_poison_staging`):**
   ```bash
   aws dynamodb query --table-name inventory_poison_staging \
     --key-condition-expression "lane_key = :lk" \
     --expression-attribute-values '{":lk":{"S":"<performanceId>:<laneId>"}}' --consistent-read
   ```
   Capture `poison_id`, `epoch`, `reason`, `from_seq`, `to_seq`, `expected_seq`, `message_id`, and `raw_payload`.
2. **Compare Against Committed Journal (`inventory_journal_batches` & `inventory_lane_control`):**
   ```bash
   aws dynamodb get-item --table-name inventory_lane_control \
     --key '{"lane_key":{"S":"CP#<performanceId>:<laneId>#<epoch>"}}' --consistent-read
   aws dynamodb query --table-name inventory_journal_batches \
     --key-condition-expression "lane_key = :lk AND begins_with(epoch_seq, :pref)" \
     --expression-attribute-values '{":lk":{"S":"<performanceId>:<laneId>"},":pref":{"S":"e0000000001#"}}' --consistent-read
   ```
3. **Remediate Root Cause:**
   Deploy any required deserialization/schema hotfix or resolve DynamoDB throttling. **Never** delete a poison item without confirming whether its mutation sequence is already committed in `inventory_journal_batches`.
4. **Controlled Redrive & Recovery:**
   Re-submit the verified immutable batch payload in sequence order to `inventory-persistence.fifo` (`MessageGroupId = <performanceId>:<laneId>`), verify checkpoint advancement past `to_seq`, clear the resolved `inventory_poison_staging` entry, and run [Runbook 01](01-inventory-lane-fencing-and-seal-rebuild.md) to exit `QUARANTINED` via `SEAL` rebuild.
