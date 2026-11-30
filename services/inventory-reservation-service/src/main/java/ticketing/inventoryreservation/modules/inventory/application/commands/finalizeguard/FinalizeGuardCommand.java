package ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard;

import java.util.Objects;
import java.util.UUID;

public record FinalizeGuardCommand(
    String operationId, UUID performanceId, int laneId, UUID customerId, UUID reservationId) {
  public FinalizeGuardCommand {
    Objects.requireNonNull(operationId, "operationId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(customerId, "customerId required");
    Objects.requireNonNull(reservationId, "reservationId required");
  }
}
