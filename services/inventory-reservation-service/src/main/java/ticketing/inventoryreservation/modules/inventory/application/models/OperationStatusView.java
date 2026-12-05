package ticketing.inventoryreservation.modules.inventory.application.models;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record OperationStatusView(
    String operationId,
    UUID reservationId,
    UUID customerId,
    UUID performanceId,
    int laneId,
    long epoch,
    long sequence,
    String status,
    boolean durableJournaled,
    Instant acceptedAt,
    Instant checkoutDeadline,
    List<ReservationLineView> lines) {
  public OperationStatusView {
    lines = lines == null ? List.of() : List.copyOf(lines);
  }
}
