package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

public enum LaneLifecycleState {
  ACTIVE,
  FENCING,
  SEALING,
  REBUILDING,
  VERIFYING,
  QUARANTINED,
  CANCELLED
}
