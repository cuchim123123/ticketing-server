package ticketing.inventoryreservation.modules.inventory.infrastructure.recovery;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Package-private mutable lane state accumulator used strictly during deterministic journal replay
 * to build immutable, conservation-checked {@link LaneStateSnapshot} instances.
 */
final class ReconstructedLaneAccumulator {
  final LaneKey laneKey;
  final long epoch;
  long sequence = 0L;
  String endHash = "GENESIS";

  final Map<UUID, Integer> effectiveCapacity = new LinkedHashMap<>();
  final Map<UUID, Integer> general = new LinkedHashMap<>();
  final Map<UUID, Integer> dedicated = new LinkedHashMap<>();
  final Map<UUID, Integer> held = new LinkedHashMap<>();
  final Map<UUID, Integer> sold = new LinkedHashMap<>();
  final Map<UUID, Integer> retired = new LinkedHashMap<>();
  final Map<UUID, Integer> inTransit = new LinkedHashMap<>();
  final Map<UUID, UUID> offerCategory = new LinkedHashMap<>();
  final Map<UUID, OfferPolicy> offerPolicies = new LinkedHashMap<>();
  final Map<UUID, Integer> remainingQuota = new LinkedHashMap<>();
  final Map<UUID, Integer> quotaTarget = new LinkedHashMap<>();
  final Map<String, Integer> customerAllowanceUsed = new LinkedHashMap<>();
  final Map<UUID, UUID> activeGuards = new LinkedHashMap<>();
  final Map<String, String> permitBindings = new LinkedHashMap<>();
  final Map<UUID, ReservationSnapshot> reservations = new LinkedHashMap<>();
  final Map<String, String> appliedOps = new LinkedHashMap<>();
  final Map<String, String> idemRecords = new LinkedHashMap<>();

  ReconstructedLaneAccumulator(LaneKey laneKey, long epoch) {
    this.laneKey = laneKey;
    this.epoch = epoch;
  }

  void loadFromSnapshot(LaneStateSnapshot snap) {
    this.sequence = snap.sequence();
    this.endHash = snap.endHash();
    for (CategoryBucket b : snap.categoryBuckets().values()) {
      UUID c = b.categoryId();
      effectiveCapacity.put(c, b.effectiveCapacity());
      general.put(c, b.generalAvailable());
      held.put(c, b.held());
      sold.put(c, b.sold());
      retired.put(c, b.retired());
      inTransit.put(c, b.inTransit());
      for (Map.Entry<UUID, Integer> d : b.dedicatedAvailableByOffer().entrySet()) {
        dedicated.put(d.getKey(), d.getValue());
        offerCategory.put(d.getKey(), c);
      }
    }
    offerPolicies.putAll(snap.offerPolicies());
    snap.offerPolicies()
        .values()
        .forEach(
            p -> {
              offerCategory.put(p.offerId(), p.categoryId());
              if (p.quantityCap() != null) {
                quotaTarget.put(p.offerId(), p.quantityCap());
              }
            });
    remainingQuota.putAll(snap.remainingQuotaByOffer());
    customerAllowanceUsed.putAll(snap.customerAllowanceUsed());
    activeGuards.putAll(snap.activeGuardsByCustomer());
    permitBindings.putAll(snap.permitBindings());
    reservations.putAll(snap.reservations());
    appliedOps.putAll(snap.appliedOperations());
    idemRecords.putAll(snap.idempotencyRecords());
  }

  void resetEpochChain() {
    this.sequence = 0L;
    this.endHash = "GENESIS";
  }

  LaneStateSnapshot toSnapshot(LaneLifecycleState state, Instant timestamp) {
    Map<UUID, Map<UUID, Integer>> dedByCat = new LinkedHashMap<>();
    for (Map.Entry<UUID, Integer> e : dedicated.entrySet()) {
      UUID catId = offerCategory.get(e.getKey());
      if (catId != null) {
        dedByCat.computeIfAbsent(catId, k -> new LinkedHashMap<>()).put(e.getKey(), e.getValue());
      }
    }
    Map<UUID, CategoryBucket> buckets = new LinkedHashMap<>();
    for (Map.Entry<UUID, Integer> capEntry : effectiveCapacity.entrySet()) {
      UUID catId = capEntry.getKey();
      buckets.put(
          catId,
          new CategoryBucket(
              catId,
              capEntry.getValue(),
              general.getOrDefault(catId, 0),
              dedByCat.getOrDefault(catId, Map.of()),
              held.getOrDefault(catId, 0),
              sold.getOrDefault(catId, 0),
              retired.getOrDefault(catId, 0),
              inTransit.getOrDefault(catId, 0)));
    }
    return new LaneStateSnapshot(
        laneKey,
        epoch,
        sequence,
        endHash,
        state,
        buckets,
        offerPolicies,
        remainingQuota,
        customerAllowanceUsed,
        activeGuards,
        permitBindings,
        reservations,
        appliedOps,
        idemRecords,
        timestamp);
  }
}
