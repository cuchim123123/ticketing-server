package ticketing.inventoryreservation.modules.inventory.application.models;

import java.util.UUID;

public record ReservationLineView(
    UUID offerId,
    UUID categoryId,
    int quantity,
    long unitPriceMinorUnits,
    String currency,
    String sourceType) {}
