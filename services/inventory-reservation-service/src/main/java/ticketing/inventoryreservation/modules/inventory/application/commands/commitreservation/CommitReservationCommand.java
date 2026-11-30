package ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation;

import java.util.Objects;
import java.util.UUID;

public record CommitReservationCommand(
    String operationId, UUID performanceId, int laneId, UUID reservationId) {
  public CommitReservationCommand {
    Objects.requireNonNull(operationId, "operationId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(reservationId, "reservationId required");
  }
}
