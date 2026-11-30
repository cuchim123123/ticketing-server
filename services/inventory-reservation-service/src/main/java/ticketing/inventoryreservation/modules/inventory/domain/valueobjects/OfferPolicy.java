package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record OfferPolicy(
    UUID offerId,
    UUID campaignId,
    UUID performanceId,
    UUID categoryId,
    long offerVersion,
    long priceMinorUnits,
    String currency,
    InventorySourceType sourceType,
    Integer quantityCap,
    Instant startsAt,
    Instant endsAt,
    Instant lastSellableAt,
    Instant checkInClosesAt,
    int checkoutDurationSeconds,
    int customerLimit,
    boolean requiresPermit,
    boolean active) {
  public OfferPolicy {
    Objects.requireNonNull(offerId, "offerId required");
    Objects.requireNonNull(campaignId, "campaignId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(categoryId, "categoryId required");
    Objects.requireNonNull(currency, "currency required");
    Objects.requireNonNull(sourceType, "sourceType required");
    Objects.requireNonNull(startsAt, "startsAt required");
    Objects.requireNonNull(endsAt, "endsAt required");
    Objects.requireNonNull(lastSellableAt, "lastSellableAt required");
    Objects.requireNonNull(checkInClosesAt, "checkInClosesAt required");
    if (priceMinorUnits < 0 || checkoutDurationSeconds <= 0 || customerLimit <= 0) {
      throw new IllegalArgumentException("Invalid offer policy bounds");
    }
  }
}
