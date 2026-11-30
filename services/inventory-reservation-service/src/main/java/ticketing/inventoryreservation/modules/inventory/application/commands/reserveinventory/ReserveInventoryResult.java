package ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.ReservationLineView;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;

public record ReserveInventoryResult(
    ReserveOutcome outcome,
    boolean replayed,
    UUID reservationId,
    String operationId,
    int laneId,
    long epoch,
    long sequence,
    Instant acceptedAt,
    Instant checkoutDeadline,
    List<ReservationLineView> lines) {
  public ReserveInventoryResult {
    lines = lines == null ? List.of() : List.copyOf(lines);
  }
}
