package ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire;

import java.util.Objects;
import java.util.UUID;

public record RestoreOrRetireCommand(
    String operationId,
    UUID performanceId,
    int laneId,
    UUID reservationId,
    boolean eligibleForResale) {
  public RestoreOrRetireCommand {
    Objects.requireNonNull(operationId, "operationId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(reservationId, "reservationId required");
  }
}
