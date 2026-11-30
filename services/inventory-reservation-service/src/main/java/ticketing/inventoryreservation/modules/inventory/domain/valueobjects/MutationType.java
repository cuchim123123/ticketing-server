package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

public enum MutationType {
  INIT_CAPACITY,
  PREPARE_ALLOCATION,
  ACTIVATE_POLICY,
  RESERVE,
  COMMIT,
  RELEASE,
  FINALIZE_GUARD,
  RESTORE,
  RETIRE,
  TRANSFER_SOURCE_DEBIT,
  TRANSFER_DEST_CREDIT,
  CLOSE_CAMPAIGN,
  FENCE_LANE,
  INSTALL_BINDING,
  REVOKE_BINDING
}
