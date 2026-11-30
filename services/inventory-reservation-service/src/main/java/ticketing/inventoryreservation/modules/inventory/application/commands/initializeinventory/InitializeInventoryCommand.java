package ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public record InitializeInventoryCommand(
    String operationId,
    UUID performanceId,
    int laneCount,
    Map<UUID, Integer> configuredCapacityByCategory) {
  public InitializeInventoryCommand {
    Objects.requireNonNull(operationId, "operationId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    configuredCapacityByCategory = Map.copyOf(configuredCapacityByCategory);
    if (laneCount <= 0 || laneCount > 64) {
      throw new IllegalArgumentException("laneCount must be between 1 and 64");
    }
  }
}
