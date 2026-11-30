package ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy;

import java.util.UUID;

public record ConfigurePolicyResult(
    String operationId, String action, UUID performanceId, int lanesUpdated) {}
