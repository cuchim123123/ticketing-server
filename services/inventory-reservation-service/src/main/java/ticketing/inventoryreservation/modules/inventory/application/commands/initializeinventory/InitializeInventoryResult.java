package ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory;

import java.util.UUID;

public record InitializeInventoryResult(
    String operationId, UUID performanceId, int laneCount, int batchesHandedOff) {}
