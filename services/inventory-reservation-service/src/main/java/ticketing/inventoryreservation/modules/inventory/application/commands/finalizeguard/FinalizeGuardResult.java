package ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard;

import java.util.UUID;

public record FinalizeGuardResult(String operationId, UUID reservationId, boolean cleared) {}
