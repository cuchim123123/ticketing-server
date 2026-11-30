package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

public enum TransferStatus {
  REQUESTED,
  SOURCE_DEBITED,
  IN_TRANSIT,
  DESTINATION_CREDITED,
  COMPLETED
}
