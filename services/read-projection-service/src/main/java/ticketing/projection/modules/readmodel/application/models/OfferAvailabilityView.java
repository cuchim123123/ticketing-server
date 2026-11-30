package ticketing.projection.modules.readmodel.application.models;

import java.time.Instant;
import java.util.UUID;

public record OfferAvailabilityView(
    UUID performanceId,
    UUID offerId,
    UUID categoryId,
    String inventorySourceType,
    int availableQuantity,
    long sourceVersion,
    Instant updatedAt) {}
