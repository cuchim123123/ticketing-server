package ticketing.inventoryreservation.modules.inventory.application.models;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

public record LaneStateSnapshot(
    LaneKey laneKey,
    long epoch,
    long sequence,
    String endHash,
    LaneLifecycleState state,
    Map<UUID, CategoryBucket> categoryBuckets,
    Map<UUID, OfferPolicy> offerPolicies,
    Map<UUID, Integer> remainingQuotaByOffer,
    Map<String, Integer> customerAllowanceUsed,
    Map<UUID, UUID> activeGuardsByCustomer,
    Map<String, String> permitBindings,
    Map<UUID, ReservationSnapshot> reservations,
    Map<String, String> appliedOperations,
    Map<String, String> idempotencyRecords,
    Instant capturedAt) {
  public LaneStateSnapshot {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(endHash, "endHash required");
    Objects.requireNonNull(state, "state required");
    categoryBuckets = categoryBuckets == null ? Map.of() : Map.copyOf(categoryBuckets);
    offerPolicies = offerPolicies == null ? Map.of() : Map.copyOf(offerPolicies);
    remainingQuotaByOffer =
        remainingQuotaByOffer == null ? Map.of() : Map.copyOf(remainingQuotaByOffer);
    customerAllowanceUsed =
        customerAllowanceUsed == null ? Map.of() : Map.copyOf(customerAllowanceUsed);
    activeGuardsByCustomer =
        activeGuardsByCustomer == null ? Map.of() : Map.copyOf(activeGuardsByCustomer);
    permitBindings = permitBindings == null ? Map.of() : Map.copyOf(permitBindings);
    reservations = reservations == null ? Map.of() : Map.copyOf(reservations);
    appliedOperations = appliedOperations == null ? Map.of() : Map.copyOf(appliedOperations);
    idempotencyRecords = idempotencyRecords == null ? Map.of() : Map.copyOf(idempotencyRecords);
    Objects.requireNonNull(capturedAt, "capturedAt required");
  }

  public LaneStateSnapshot(
      LaneKey laneKey,
      long epoch,
      long sequence,
      String endHash,
      LaneLifecycleState state,
      Map<UUID, CategoryBucket> categoryBuckets,
      Map<UUID, OfferPolicy> offerPolicies,
      Map<UUID, Integer> remainingQuotaByOffer,
      Map<String, Integer> customerAllowanceUsed,
      Map<UUID, UUID> activeGuardsByCustomer,
      Map<String, String> permitBindings,
      Map<UUID, ReservationSnapshot> reservations,
      Instant capturedAt) {
    this(
        laneKey,
        epoch,
        sequence,
        endHash,
        state,
        categoryBuckets,
        offerPolicies,
        remainingQuotaByOffer,
        customerAllowanceUsed,
        activeGuardsByCustomer,
        permitBindings,
        reservations,
        Map.of(),
        Map.of(),
        capturedAt);
  }
}
