package ticketing.inventoryreservation.modules.inventory.domain.policies;

import java.time.Instant;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

/**
 * ADR-01 & COR-004 authoritative acceptance cutoff policy: t >= startsAt, t < min(E, L, permitExp,
 * authLeaseExp, leaseNotAfter), and t + D <= K.
 */
public final class CutoffPolicy {
  private CutoffPolicy() {}

  public static Instant computeFrozenCheckoutDeadline(
      OfferPolicy policy,
      Instant logicalNow,
      Instant leaseNotAfter,
      Instant authLeaseExpiresAt,
      Instant permitExpiresAt) {
    if (logicalNow.isBefore(policy.startsAt())) {
      throw new InventoryDomainException(
          InventoryErrorCode.SALES_WINDOW_CLOSED, "Campaign sales window has not opened yet");
    }
    Instant effectiveCutoff = minInstant(policy.endsAt(), policy.lastSellableAt());
    effectiveCutoff = minInstant(effectiveCutoff, leaseNotAfter);
    if (authLeaseExpiresAt != null) {
      effectiveCutoff = minInstant(effectiveCutoff, authLeaseExpiresAt);
    }
    if (policy.requiresPermit()) {
      if (permitExpiresAt == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID,
            "Controlled admission permit expiry is required");
      }
      effectiveCutoff = minInstant(effectiveCutoff, permitExpiresAt);
    }
    if (!logicalNow.isBefore(effectiveCutoff)) {
      throw new InventoryDomainException(
          InventoryErrorCode.SALES_WINDOW_CLOSED,
          "Logical acceptance time reached or exceeded cutoff");
    }
    Instant checkoutDeadline = logicalNow.plusSeconds(policy.checkoutDurationSeconds());
    if (checkoutDeadline.isAfter(policy.checkInClosesAt())) {
      throw new InventoryDomainException(
          InventoryErrorCode.CHECKOUT_EXCEEDS_CHECKIN_CLOSE,
          "Full checkout duration exceeds check-in close cutoff K");
    }
    return checkoutDeadline;
  }

  private static Instant minInstant(Instant a, Instant b) {
    return a.isBefore(b) ? a : b;
  }
}
