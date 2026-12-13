package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.policies.BasketDemandPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationLine;

/**
 * Pure validation & stock/allowance helper for {@link InMemoryReservationSimulator}, ensuring all
 * preconditions are verified prior to any mutation.
 */
final class InMemoryReserveValidator {
  private InMemoryReserveValidator() {}

  static Instant validateCutoffsAndPermit(
      InMemoryLaneSlot slot,
      BasketDemandPolicy.AggregatedBasket basket,
      LaneLease lease,
      UUID customerId,
      UUID campaignId,
      Instant authLeaseExpiresAt,
      String permitBindingKey,
      Instant permitExpiresAt,
      Instant now) {
    if (now.isBefore(basket.latestStartsAt())) {
      throw new InventoryDomainException(
          InventoryErrorCode.SALES_WINDOW_CLOSED, "Campaign sales window has not opened yet");
    }
    Instant cutoff =
        basket.earliestEndsAt().isBefore(basket.earliestLastSellableAt())
            ? basket.earliestEndsAt()
            : basket.earliestLastSellableAt();
    if (lease.leaseNotAfter().isBefore(cutoff)) {
      cutoff = lease.leaseNotAfter();
    }
    if (authLeaseExpiresAt != null && authLeaseExpiresAt.isBefore(cutoff)) {
      cutoff = authLeaseExpiresAt;
    }
    if (basket.requiresPermit()) {
      if (permitBindingKey == null || permitBindingKey.isBlank()) {
        throw new InventoryDomainException(
            InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID, "Permit binding key required");
      }
      String bindingState = slot.permitBindings.get(permitBindingKey);
      if (bindingState == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID,
            "Permit binding is missing, revoked, or already consumed");
      }
      if (bindingState.startsWith("ACTIVE|")) {
        String[] parts = bindingState.split("\\|");
        if (parts.length != 4
            || !customerId.toString().equals(parts[1])
            || !campaignId.toString().equals(parts[2])) {
          throw new InventoryDomainException(
              InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID,
              "Permit binding does not match customer or campaign");
        }
        Instant boundExp;
        try {
          boundExp = Instant.ofEpochMilli(Long.parseLong(parts[3]));
        } catch (NumberFormatException ex) {
          throw new InventoryDomainException(
              InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID, "Permit binding expiry malformed");
        }
        if (!now.isBefore(boundExp)) {
          throw new InventoryDomainException(
              InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID, "Permit binding has expired");
        }
        if (boundExp.isBefore(cutoff)) {
          cutoff = boundExp;
        }
      } else if ("ACTIVE".equals(bindingState)) {
        if (permitExpiresAt == null) {
          throw new InventoryDomainException(
              InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID, "Permit expiry required");
        }
        if (permitExpiresAt.isBefore(cutoff)) {
          cutoff = permitExpiresAt;
        }
      } else {
        throw new InventoryDomainException(
            InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID,
            "Permit binding is missing, revoked, or already consumed");
      }
    }
    if (!now.isBefore(cutoff)) {
      throw new InventoryDomainException(
          InventoryErrorCode.SALES_WINDOW_CLOSED, "Logical acceptance time reached cutoff");
    }
    Instant deadline = now.plusSeconds(basket.tightestCheckoutDurationSeconds());
    if (deadline.isAfter(basket.earliestCheckInClosesAt())) {
      throw new InventoryDomainException(
          InventoryErrorCode.CHECKOUT_EXCEEDS_CHECKIN_CLOSE,
          "Full checkout duration exceeds check-in close cutoff K");
    }
    return deadline;
  }

  static void validateAllowancesAndStock(
      InMemoryLaneSlot slot,
      BasketDemandPolicy.AggregatedBasket basket,
      UUID campaignId,
      UUID customerId) {
    int campUsed = slot.customerAllowanceUsed.getOrDefault(campaignId + ":" + customerId, 0);
    int perfUsed = slot.customerAllowanceUsed.getOrDefault("PERF:" + customerId, 0);
    if (campUsed + basket.totalQuantity() > basket.tightestCampaignCustomerLimit()
        || perfUsed + basket.totalQuantity() > basket.tightestPerformanceCustomerLimit()) {
      throw new InventoryDomainException(
          InventoryErrorCode.CUSTOMER_LIMIT_EXCEEDED, "Customer purchase limit exceeded");
    }
    for (Map.Entry<UUID, Integer> g : basket.generalDemandByCategory().entrySet()) {
      InMemoryLaneSlot.MutableBucket b = slot.buckets.get(g.getKey());
      if (b == null || b.generalAvailable < g.getValue()) {
        throw new InventoryDomainException(
            InventoryErrorCode.INSUFFICIENT_STOCK, "Insufficient general stock");
      }
    }
    for (Map.Entry<UUID, Integer> d : basket.dedicatedDemandByOffer().entrySet()) {
      UUID catId = slot.offerToCategory.get(d.getKey());
      InMemoryLaneSlot.MutableBucket b = catId == null ? null : slot.buckets.get(catId);
      if (b == null || b.dedicatedByOffer.getOrDefault(d.getKey(), 0) < d.getValue()) {
        throw new InventoryDomainException(
            InventoryErrorCode.INSUFFICIENT_STOCK, "Insufficient dedicated stock");
      }
    }
    for (Map.Entry<UUID, Integer> q : basket.quotaDemandByOffer().entrySet()) {
      Integer remQ = slot.remainingQuotaByOffer.get(q.getKey());
      if (remQ != null && remQ < q.getValue()) {
        throw new InventoryDomainException(
            InventoryErrorCode.OFFER_CAP_EXCEEDED, "Offer quantity cap exceeded");
      }
    }
  }

  static void applyStockAndAllowanceDeductions(
      InMemoryLaneSlot slot,
      BasketDemandPolicy.AggregatedBasket basket,
      UUID campaignId,
      UUID customerId,
      UUID reservationId,
      String permitBindingKey) {
    for (Map.Entry<UUID, Integer> g : basket.generalDemandByCategory().entrySet()) {
      InMemoryLaneSlot.MutableBucket b = slot.buckets.get(g.getKey());
      b.generalAvailable -= g.getValue();
      b.held += g.getValue();
      b.assertConserved();
    }
    for (Map.Entry<UUID, Integer> d : basket.dedicatedDemandByOffer().entrySet()) {
      InMemoryLaneSlot.MutableBucket b = slot.buckets.get(slot.offerToCategory.get(d.getKey()));
      b.dedicatedByOffer.merge(d.getKey(), -d.getValue(), Integer::sum);
      b.held += d.getValue();
      b.assertConserved();
    }
    for (Map.Entry<UUID, Integer> q : basket.quotaDemandByOffer().entrySet()) {
      Integer remQ = slot.remainingQuotaByOffer.get(q.getKey());
      if (remQ != null) {
        slot.remainingQuotaByOffer.put(q.getKey(), remQ - q.getValue());
      }
    }
    String campKey = campaignId + ":" + customerId;
    String perfKey = "PERF:" + customerId;
    slot.customerAllowanceUsed.put(
        campKey, slot.customerAllowanceUsed.getOrDefault(campKey, 0) + basket.totalQuantity());
    slot.customerAllowanceUsed.put(
        perfKey, slot.customerAllowanceUsed.getOrDefault(perfKey, 0) + basket.totalQuantity());
    slot.activeGuardsByCustomer.put(customerId, reservationId);
    if (basket.requiresPermit()) {
      slot.permitBindings.put(permitBindingKey, "CONSUMED:" + reservationId);
    }
  }

  static void restoreOrRetireLine(
      InMemoryLaneSlot slot,
      InMemoryLaneSlot.MutableBucket bucket,
      ReservationLine ln,
      boolean sellable) {
    if (!sellable) {
      bucket.retired += ln.quantity();
      return;
    }
    OfferPolicy pol = slot.offerPolicies.get(ln.offerId());
    if (ln.sourceType() == InventorySourceType.DEDICATED && pol != null && pol.active()) {
      bucket.dedicatedByOffer.merge(ln.offerId(), ln.quantity(), Integer::sum);
    } else {
      bucket.generalAvailable += ln.quantity();
    }
    Integer remQ = slot.remainingQuotaByOffer.get(ln.offerId());
    if (remQ != null) {
      slot.remainingQuotaByOffer.put(ln.offerId(), remQ + ln.quantity());
    }
  }

  static void decrementAllowances(
      InMemoryLaneSlot slot, UUID campaignId, UUID customerId, int qty) {
    String campKey = campaignId + ":" + customerId;
    String perfKey = "PERF:" + customerId;
    slot.customerAllowanceUsed.put(
        campKey, Math.max(0, slot.customerAllowanceUsed.getOrDefault(campKey, 0) - qty));
    slot.customerAllowanceUsed.put(
        perfKey, Math.max(0, slot.customerAllowanceUsed.getOrDefault(perfKey, 0) - qty));
  }
}
