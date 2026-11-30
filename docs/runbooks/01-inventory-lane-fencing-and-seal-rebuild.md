# Runbook 01 — Inventory Lane Fencing & SEAL-Based Recovery (ADR-01 / ADR-02)

## Trigger Conditions

- `InventoryConservationViolation` alert firing (`C != G + sum(D) + H + S + X + T`)
- `InventoryLaneQuarantined` alert firing
- Suspected Redis primary crash, memory saturation, or stale writer fencing breach on `{perf:P:lane:L}`

## Non-Negotiable Safety Rules

1. **NEVER** rely on empty SQS queue depth, Redis `WAIT`, or `MAX(seq)` to declare recovery complete.
2. **NEVER** reopen a lane directly to `ACTIVE` without an immutable same-group `SEAL` message processed by the persistence worker and verified stock conservation.
3. **NEVER** flush or manually seed Redis inventory keys by hand.

## Procedure

1. **Fence Lane & Increment Epoch (`ACTIVE -> FENCING -> SEALING`):**
   - Execute authorized operator recovery command against `inventory-reservation-service` to fence `(performanceId, laneId)`, incrementing `epoch` (`oldEpoch -> newEpoch`) and emitting a `SEAL(oldEpoch)` message into `inventory-persistence.fifo` using the **exact same `MessageGroupId = performanceId:laneId`** (no epoch suffix).
   - Verify old-epoch Lua writes immediately fail with `EPOCH_FENCED`.
2. **Drain & Verify Contiguous Prefix up to `SEAL` (`SEALING -> REBUILDING`):**
   - Wait for `inventory-persistence-worker` to consume and apply all contiguous `MUTATION_BATCH` records for `oldEpoch` until `SEAL(oldEpoch)` is observed.
   - Check `inventory_poison_staging` for any staged malformed batch on `(performanceId, laneId)`. If non-empty, resolve via [Runbook 02](02-handoff-poison-staging-and-redrive.md) before proceeding.
3. **Rebuild & Verify (`REBUILDING -> VERIFYING -> ACTIVE(newEpoch)`):**
   - Trigger deterministic rebuild from DynamoDB `inventory_ledger` into a clean Redis shard incarnation pinned to `newEpoch`.
   - Assert exact conservation equation: `C = G + sum(D) + H + S + X + T` across every category and campaign on the lane, plus zero negative counters and zero duplicate reservation IDs.
   - Only when verification returns `VERIFIED` does the lane transition to `ACTIVE(newEpoch)`. Any verification discrepancy leaves the lane `QUARANTINED` for engineering forensic analysis.
4. **Audit Record:** Record operator identity, incident ticket, `oldEpoch`, `newEpoch`, `sealedSeq`, and verification checksum in the audit log.
