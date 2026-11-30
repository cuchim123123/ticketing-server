package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record EscrowTransfer(
    UUID transferId,
    UUID performanceId,
    int sourceLaneId,
    int destinationLaneId,
    UUID categoryId,
    UUID offerId,
    InventorySourceType sourceType,
    int quantity,
    int quotaQuantity,
    TransferStatus status,
    Long sourceDebitEpoch,
    Long sourceDebitSeq,
    Long destCreditEpoch,
    Long destCreditSeq,
    Instant updatedAt) {
  public EscrowTransfer {
    Objects.requireNonNull(transferId, "transferId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(categoryId, "categoryId required");
    Objects.requireNonNull(sourceType, "sourceType required");
    Objects.requireNonNull(status, "status required");
    Objects.requireNonNull(updatedAt, "updatedAt required");
    if (sourceLaneId < 0 || destinationLaneId < 0 || sourceLaneId == destinationLaneId) {
      throw new IllegalArgumentException("Invalid source/destination lanes");
    }
    if (quantity <= 0 || quotaQuantity < 0) {
      throw new IllegalArgumentException("Invalid transfer quantities");
    }
  }
}
