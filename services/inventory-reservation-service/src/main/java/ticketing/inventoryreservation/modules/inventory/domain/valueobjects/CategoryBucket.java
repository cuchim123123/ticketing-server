package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;

/**
 * Conservation model per ADR-02: C = G + sum(D_offer) + H + S + X + T, all buckets non-negative.
 */
public record CategoryBucket(
    UUID categoryId,
    int effectiveCapacity,
    int generalAvailable,
    Map<UUID, Integer> dedicatedAvailableByOffer,
    int held,
    int sold,
    int retired,
    int inTransit) {
  public CategoryBucket {
    Objects.requireNonNull(categoryId, "categoryId required");
    dedicatedAvailableByOffer =
        dedicatedAvailableByOffer == null ? Map.of() : Map.copyOf(dedicatedAvailableByOffer);
    assertConserved(
        categoryId,
        effectiveCapacity,
        generalAvailable,
        dedicatedAvailableByOffer,
        held,
        sold,
        retired,
        inTransit);
  }

  public int totalDedicatedAvailable() {
    return dedicatedAvailableByOffer.values().stream().mapToInt(Integer::intValue).sum();
  }

  public static void assertConserved(
      UUID categoryId,
      int effectiveCapacity,
      int generalAvailable,
      Map<UUID, Integer> dedicatedByOffer,
      int held,
      int sold,
      int retired,
      int inTransit) {
    if (effectiveCapacity < 0
        || generalAvailable < 0
        || held < 0
        || sold < 0
        || retired < 0
        || inTransit < 0) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Negative inventory bucket detected for category " + categoryId);
    }
    int dedicatedSum = 0;
    for (Integer v : dedicatedByOffer.values()) {
      if (v == null || v < 0) {
        throw new InventoryDomainException(
            InventoryErrorCode.CONSERVATION_VIOLATION,
            "Negative dedicated bucket detected for category " + categoryId);
      }
      dedicatedSum += v;
    }
    long total = (long) generalAvailable + dedicatedSum + held + sold + retired + inTransit;
    if (total != effectiveCapacity) {
      throw new InventoryDomainException(
          InventoryErrorCode.CONSERVATION_VIOLATION,
          "Conservation invariant violated for category "
              + categoryId
              + ": expected C="
              + effectiveCapacity
              + " but got G+D+H+S+X+T="
              + total);
    }
  }
}
