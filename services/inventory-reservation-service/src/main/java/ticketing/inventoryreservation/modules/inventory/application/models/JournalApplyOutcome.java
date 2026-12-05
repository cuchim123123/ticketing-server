package ticketing.inventoryreservation.modules.inventory.application.models;

public enum JournalApplyOutcome {
  APPLIED,
  DUPLICATE,
  CONFLICTING_DUPLICATE,
  STALE_POST_SEAL_REJECTED,
  GAP_DETECTED,
  HASH_MISMATCH,
  CORRUPT_BATCH
}
