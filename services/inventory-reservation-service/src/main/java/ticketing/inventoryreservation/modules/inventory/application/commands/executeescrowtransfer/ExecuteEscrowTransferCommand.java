package ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer;

import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;

public record ExecuteEscrowTransferCommand(
    UUID transferId,
    UUID performanceId,
    int sourceLaneId,
    int destinationLaneId,
    UUID categoryId,
    UUID offerId,
    InventorySourceType sourceType,
    int quantity,
    int quotaQuantity) {
  public ExecuteEscrowTransferCommand {
    Objects.requireNonNull(transferId, "transferId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(categoryId, "categoryId required");
    Objects.requireNonNull(sourceType, "sourceType required");
  }
}
