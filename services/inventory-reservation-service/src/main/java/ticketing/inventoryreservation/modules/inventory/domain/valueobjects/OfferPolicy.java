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
    int performanceCustomerLimit,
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
    if (performanceCustomerLimit <= 0) {
      performanceCustomerLimit = customerLimit;
    }
  }

  public OfferPolicy(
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
    this(
        offerId,
        campaignId,
        performanceId,
        categoryId,
        offerVersion,
        priceMinorUnits,
        currency,
        sourceType,
        quantityCap,
        startsAt,
        endsAt,
        lastSellableAt,
        checkInClosesAt,
        checkoutDurationSeconds,
        customerLimit,
        customerLimit,
        requiresPermit,
        active);
  }

  public OfferPolicy withQuantityCap(Integer laneQuantityCap) {
    return new OfferPolicy(
        offerId,
        campaignId,
        performanceId,
        categoryId,
        offerVersion,
        priceMinorUnits,
        currency,
        sourceType,
        laneQuantityCap,
        startsAt,
        endsAt,
        lastSellableAt,
        checkInClosesAt,
        checkoutDurationSeconds,
        customerLimit,
        performanceCustomerLimit,
        requiresPermit,
        active);
  }

  public OfferPolicy deactivated() {
    return new OfferPolicy(
        offerId,
        campaignId,
        performanceId,
        categoryId,
        offerVersion,
        priceMinorUnits,
        currency,
        sourceType,
        quantityCap,
        startsAt,
        endsAt,
        lastSellableAt,
        checkInClosesAt,
        checkoutDurationSeconds,
        customerLimit,
        performanceCustomerLimit,
        requiresPermit,
        false);
  }
}
