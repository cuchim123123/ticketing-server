package ticketing.inventoryreservation.modules.inventory.application.models;

import java.util.Objects;
import java.util.UUID;

public record RequestedItem(UUID offerId, long offerVersion, int quantity) {
  public RequestedItem {
    Objects.requireNonNull(offerId, "offerId required");
    if (quantity <= 0) {
      throw new IllegalArgumentException("quantity must be positive");
    }
  }
}
