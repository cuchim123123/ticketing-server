package ticketing.inventoryreservation.modules.inventory.presentation.http.getreservationoperation;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record GetReservationOperationResponse(
    String operationId,
    UUID reservationId,
    UUID performanceId,
    int laneId,
    long epoch,
    long sequence,
    String status,
    boolean durableJournaled,
    Instant acceptedAt,
    Instant checkoutDeadline,
    List<Line> lines) {
  public GetReservationOperationResponse {
    lines = lines == null ? List.of() : List.copyOf(lines);
  }

  public record Line(
      UUID offerId,
      UUID categoryId,
      int quantity,
      long unitPriceMinorUnits,
      String currency,
      String sourceType) {}
}
