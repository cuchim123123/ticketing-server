package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record ReservationLine(
    UUID offerId,
    UUID categoryId,
    int quantity,
    long unitPriceMinorUnits,
    String currency,
    InventorySourceType sourceType) {
  public ReservationLine {
    Objects.requireNonNull(offerId, "offerId required");
    Objects.requireNonNull(categoryId, "categoryId required");
    Objects.requireNonNull(currency, "currency required");
    Objects.requireNonNull(sourceType, "sourceType required");
    if (quantity <= 0) {
      throw new IllegalArgumentException("quantity must be positive");
    }
    if (unitPriceMinorUnits < 0) {
      throw new IllegalArgumentException("unitPriceMinorUnits must be non-negative");
    }
  }
}
