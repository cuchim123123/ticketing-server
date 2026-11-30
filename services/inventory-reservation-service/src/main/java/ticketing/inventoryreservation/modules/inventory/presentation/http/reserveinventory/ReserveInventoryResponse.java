package ticketing.inventoryreservation.modules.inventory.presentation.http.reserveinventory;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record ReserveInventoryResponse(
    String outcome,
    boolean replayed,
    UUID reservationId,
    String operationId,
    int laneId,
    long epoch,
    long sequence,
    Instant acceptedAt,
    Instant checkoutDeadline,
    List<Line> lines) {
  public ReserveInventoryResponse {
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
