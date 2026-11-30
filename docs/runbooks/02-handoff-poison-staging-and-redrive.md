# Runbook 02 — Handoff Poison Staging & Controlled Redrive (ADR-01)

## Trigger Conditions

- `InventoryPoisonStagingNonZero` alert firing
- `InventoryPendingHandoffAgeHigh` alert (> 30s) accompanied by sequence gaps in `inventory-persistence-worker`

## Architectural Context

Per `ADR-01`, `inventory-persistence.fifo` has **no automatic SQS Dead-Letter Queue (`redrive_policy`)**. Removing a failing message automatically via SQS DLQ would allow subsequent messages in the same `MessageGroupId` to skip ahead and silently corrupt prefix ordering. Instead, unprocessable batches are written durably to DynamoDB `inventory_poison_staging`, and the affected lane halts contiguous checkpoint advancement.

## Procedure

1. **Inspect Staged Record:**
   - Query `inventory_poison_staging` by `lane_pk = performanceId:laneId`.
   - Capture `epoch`, `seq`, `batchId`, payload checksum, failure classification (deserialization error vs transient DynamoDB throttling vs schema mismatch), and receive timestamp.
2. **Fence Affected Lane if Gap Exceeds SLA:**
   - Do not wait past 10% of SQS 14-day retention horizon. If the failure is non-transient (code bug or schema drift), fence the lane (`FENCING`) to isolate unaffected lanes and campaigns.
3. **Remediate Root Cause:**
   - Deploy hotfix to `inventory-persistence-worker` or repair DynamoDB capacity/IAM fault.
   - **Never** manually delete a `inventory_poison_staging` item without confirming whether its logical reservation mutation was already committed or rolled back in `inventory_ledger`.
4. **Authorized Redrive & Verification:**
   - Execute audited redrive command re-applying the exact immutable batch payload in sequence order against `inventory_ledger` (idempotent on `batchId` / `seq`).
   - Confirm contiguous checkpoint advances past `seq`, `inventory_poison_staging` clears for that `lane_pk`, and `InventoryPendingHandoffAgeHigh` returns to baseline (`< 2s`).
   - If the lane was fenced, complete [Runbook 01](01-inventory-lane-fencing-and-seal-rebuild.md) `SEAL` rebuild before reopening.
