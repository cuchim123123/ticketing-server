package ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation;

import java.util.Objects;
import java.util.UUID;

public record ReleaseReservationCommand(
    String operationId,
    UUID performanceId,
    int laneId,
    UUID reservationId,
    String releaseAuthorizationId,
    boolean stillSellable) {
  public ReleaseReservationCommand {
    Objects.requireNonNull(operationId, "operationId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(reservationId, "reservationId required");
  }
}
