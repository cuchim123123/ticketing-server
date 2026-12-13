package ticketing.inventoryreservation.modules.inventory.domain.policies;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

/**
 * Pure domain policy aggregating basket demand across repeated offers and distinct offers sharing
 * the same general stock source before any validation or mutation executes.
 */
public final class BasketDemandPolicy {
  private BasketDemandPolicy() {}

  public record LineRequest(UUID offerId, long offerVersion, int quantity) {}

  public record AggregatedBasket(
      Map<UUID, Integer> generalDemandByCategory,
      Map<UUID, Integer> dedicatedDemandByOffer,
      Map<UUID, Integer> quotaDemandByOffer,
      int totalQuantity,
      Instant latestStartsAt,
      Instant earliestEndsAt,
      Instant earliestLastSellableAt,
      Instant earliestCheckInClosesAt,
      int tightestCheckoutDurationSeconds,
      int tightestCampaignCustomerLimit,
      int tightestPerformanceCustomerLimit,
      boolean requiresPermit,
      boolean restricted,
      Set<UUID> requiredCustomerGroupIds) {
    public AggregatedBasket {
      generalDemandByCategory = Map.copyOf(generalDemandByCategory);
      dedicatedDemandByOffer = Map.copyOf(dedicatedDemandByOffer);
      quotaDemandByOffer = Map.copyOf(quotaDemandByOffer);
      requiredCustomerGroupIds =
          requiredCustomerGroupIds == null ? Set.of() : Set.copyOf(requiredCustomerGroupIds);
    }

    public void assertCallerEligible(Set<String> verifiedCallerGroups) {
      if (!restricted) {
        return;
      }
      if (requiredCustomerGroupIds.isEmpty()
          || verifiedCallerGroups == null
          || verifiedCallerGroups.isEmpty()) {
        throw new InventoryDomainException(
            InventoryErrorCode.UNAUTHORIZED_OR_INELIGIBLE,
            "Caller is not eligible for RESTRICTED campaign");
      }
      for (UUID groupId : requiredCustomerGroupIds) {
        if (verifiedCallerGroups.contains(groupId.toString())) {
          return;
        }
      }
      throw new InventoryDomainException(
          InventoryErrorCode.UNAUTHORIZED_OR_INELIGIBLE,
          "Caller lacks required customer group eligibility for RESTRICTED campaign");
    }

    @Override
    public Map<UUID, Integer> generalDemandByCategory() {
      return Map.copyOf(generalDemandByCategory);
    }

    @Override
    public Map<UUID, Integer> dedicatedDemandByOffer() {
      return Map.copyOf(dedicatedDemandByOffer);
    }

    @Override
    public Map<UUID, Integer> quotaDemandByOffer() {
      return Map.copyOf(quotaDemandByOffer);
    }
  }

  public static AggregatedBasket aggregate(
      UUID campaignId,
      UUID performanceId,
      List<LineRequest> items,
      Map<UUID, OfferPolicy> policiesByOffer) {
    Objects.requireNonNull(campaignId, "campaignId required");
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(items, "items required");
    Objects.requireNonNull(policiesByOffer, "policiesByOffer required");
    if (items.isEmpty()) {
      throw new InventoryDomainException(
          InventoryErrorCode.INVALID_REQUEST, "Reservation items must not be empty");
    }

    Map<UUID, Integer> generalDemand = new LinkedHashMap<>();
    Map<UUID, Integer> dedicatedDemand = new LinkedHashMap<>();
    Map<UUID, Integer> quotaDemand = new LinkedHashMap<>();
    int totalQty = 0;

    Instant latestStarts = null;
    Instant earliestEnds = null;
    Instant earliestLastSellable = null;
    Instant earliestCheckInCloses = null;
    int tightestCheckoutDuration = Integer.MAX_VALUE;
    int tightestCampaignLimit = Integer.MAX_VALUE;
    int tightestPerfLimit = Integer.MAX_VALUE;
    boolean requiresPermit = false;
    boolean restricted = false;
    Set<UUID> requiredGroups = new LinkedHashSet<>();

    for (LineRequest item : items) {
      if (item.quantity() <= 0) {
        throw new InventoryDomainException(
            InventoryErrorCode.INVALID_REQUEST, "Requested item quantity must be positive");
      }
      OfferPolicy policy = policiesByOffer.get(item.offerId());
      if (policy == null
          || !policy.active()
          || !policy.campaignId().equals(campaignId)
          || !policy.performanceId().equals(performanceId)) {
        throw new InventoryDomainException(
            InventoryErrorCode.STALE_OFFER_VERSION,
            "Offer policy is missing, inactive, or does not match campaign/performance: "
                + item.offerId());
      }
      if (policy.offerVersion() != item.offerVersion()) {
        throw new InventoryDomainException(
            InventoryErrorCode.STALE_OFFER_VERSION,
            "Stale offer version for offer "
                + item.offerId()
                + ": expected "
                + policy.offerVersion()
                + " got "
                + item.offerVersion());
      }

      totalQty = Math.addExact(totalQty, item.quantity());
      if (policy.sourceType() == InventorySourceType.GENERAL) {
        generalDemand.merge(policy.categoryId(), item.quantity(), Math::addExact);
      } else {
        dedicatedDemand.merge(policy.offerId(), item.quantity(), Math::addExact);
      }
      quotaDemand.merge(policy.offerId(), item.quantity(), Math::addExact);

      latestStarts =
          latestStarts == null || policy.startsAt().isAfter(latestStarts)
              ? policy.startsAt()
              : latestStarts;
      earliestEnds =
          earliestEnds == null || policy.endsAt().isBefore(earliestEnds)
              ? policy.endsAt()
              : earliestEnds;
      earliestLastSellable =
          earliestLastSellable == null || policy.lastSellableAt().isBefore(earliestLastSellable)
              ? policy.lastSellableAt()
              : earliestLastSellable;
      earliestCheckInCloses =
          earliestCheckInCloses == null || policy.checkInClosesAt().isBefore(earliestCheckInCloses)
              ? policy.checkInClosesAt()
              : earliestCheckInCloses;
      tightestCheckoutDuration =
          Math.min(tightestCheckoutDuration, policy.checkoutDurationSeconds());
      tightestCampaignLimit = Math.min(tightestCampaignLimit, policy.customerLimit());
      tightestPerfLimit = Math.min(tightestPerfLimit, policy.performanceCustomerLimit());
      requiresPermit = requiresPermit || policy.requiresPermit();
      if (policy.restrictedVisibility()) {
        restricted = true;
        requiredGroups.addAll(policy.eligibleCustomerGroupIds());
      }
    }

    return new AggregatedBasket(
        Map.copyOf(generalDemand),
        Map.copyOf(dedicatedDemand),
        Map.copyOf(quotaDemand),
        totalQty,
        latestStarts,
        earliestEnds,
        earliestLastSellable,
        earliestCheckInCloses,
        tightestCheckoutDuration,
        tightestCampaignLimit,
        tightestPerfLimit,
        requiresPermit,
        restricted,
        Set.copyOf(requiredGroups));
  }
}
