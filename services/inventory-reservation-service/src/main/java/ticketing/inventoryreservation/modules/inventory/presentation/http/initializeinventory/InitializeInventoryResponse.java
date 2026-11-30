package ticketing.inventoryreservation.modules.inventory.presentation.http.initializeinventory;

import java.util.UUID;

public record InitializeInventoryResponse(
    String operationId, UUID performanceId, int laneCount, int batchesHandedOff) {}
