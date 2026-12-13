package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxPublishRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;

/**
 * Per-lane in-memory state slot mirroring one Redis hash-tag shard for {@code @Profile("test")}.
 * Guarded by a per-lane {@link ReentrantLock} so independent lanes run concurrently.
 */
final class InMemoryLaneSlot {
  final ReentrantLock lock = new ReentrantLock();
  final LaneKey laneKey;
  final long epoch;
  final String ownerInstanceId;
  LaneLifecycleState state = LaneLifecycleState.ACTIVE;
  volatile long sequence = 0L;
  volatile long ackedSequence = 0L;
  String endHash = "GENESIS";

  final Map<UUID, MutableBucket> buckets = new LinkedHashMap<>();
  final Map<UUID, UUID> offerToCategory = new LinkedHashMap<>();
  final Map<UUID, OfferPolicy> offerPolicies = new LinkedHashMap<>();
  final Map<UUID, Integer> remainingQuotaByOffer = new LinkedHashMap<>();
  final Map<UUID, Integer> allocTargetByOffer = new LinkedHashMap<>();
  final Map<UUID, Integer> quotaTargetByOffer = new LinkedHashMap<>();
  final Map<String, Integer> customerAllowanceUsed = new LinkedHashMap<>();
  final Map<UUID, UUID> activeGuardsByCustomer = new LinkedHashMap<>();
  final Map<String, String> permitBindings = new LinkedHashMap<>();
  final Map<UUID, ReservationSnapshot> reservations = new LinkedHashMap<>();
  final Map<Long, UUID> seqToReservationId = new LinkedHashMap<>();
  final Map<String, IdemRecord> idempotency = new LinkedHashMap<>();
  final Map<String, String> appliedOps = new LinkedHashMap<>();
  final TreeMap<Long, OutboxPublishRecord> outbox = new TreeMap<>();

  record IdemRecord(String fingerprint, UUID reservationId) {}

  static final class MutableBucket {
    final UUID categoryId;
    int effectiveCapacity;
    int generalAvailable;
    final Map<UUID, Integer> dedicatedByOffer = new LinkedHashMap<>();
    int held;
    int sold;
    int retired;
    int inTransit;

    MutableBucket(UUID categoryId, int initialCapacity) {
      this.categoryId = categoryId;
      this.effectiveCapacity = initialCapacity;
      this.generalAvailable = initialCapacity;
    }

    void assertConserved() {
      int dedSum = dedicatedByOffer.values().stream().mapToInt(Integer::intValue).sum();
      if (effectiveCapacity < 0
          || generalAvailable < 0
          || held < 0
          || sold < 0
          || retired < 0
          || inTransit < 0
          || dedicatedByOffer.values().stream().anyMatch(v -> v < 0)
          || effectiveCapacity != generalAvailable + dedSum + held + sold + retired + inTransit) {
        throw new InventoryDomainException(
            InventoryErrorCode.CONSERVATION_VIOLATION,
            "Inventory conservation violated on category " + categoryId);
      }
    }
  }

  InMemoryLaneSlot(LaneKey laneKey, long epoch, String ownerInstanceId) {
    this.laneKey = laneKey;
    this.epoch = epoch;
    this.ownerInstanceId = ownerInstanceId;
  }

  void requireActiveOwner(long expectedEpoch, String expectedOwner) {
    if (state != LaneLifecycleState.ACTIVE
        || epoch != expectedEpoch
        || !ownerInstanceId.equals(expectedOwner)) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Lane fenced or stale epoch/owner on " + laneKey.fifoGroupId());
    }
  }

  LaneMutationReceipt parseReplayReceipt(String storedOp) {
    String[] parts = storedOp.split("\\|", 3);
    long opEpoch = Long.parseLong(parts[0]);
    long opSeq = Long.parseLong(parts[1]);
    String outcome = parts.length > 2 ? parts[2] : "REPLAYED";
    boolean alreadyAcked = opEpoch < epoch || opSeq <= ackedSequence;
    return new LaneMutationReceipt(laneKey, opEpoch, opSeq, true, alreadyAcked, outcome);
  }

  long appendAtomicOutbox(
      String owner,
      String operationId,
      MutationType type,
      String payloadHash,
      Instant now,
      UUID reservationId,
      String detailJson,
      HashPort hashPort) {
    String prior = this.endHash;
    long seq = this.sequence + 1L;
    String nextHash = hashPort.chainHashHex(prior + "|" + epoch + "|" + seq + "|" + payloadHash);
    MutationRecord rec =
        new MutationRecord(
            epoch,
            seq,
            operationId,
            type,
            payloadHash,
            prior,
            nextHash,
            now,
            reservationId,
            detailJson);
    this.outbox.put(seq, new OutboxPublishRecord(laneKey, epoch, seq, owner, rec));
    this.sequence = seq;
    this.endHash = nextHash;
    return seq;
  }

  LaneStateSnapshot toSnapshot() {
    Map<UUID, CategoryBucket> immutableBuckets = new LinkedHashMap<>();
    for (MutableBucket b : buckets.values()) {
      immutableBuckets.put(
          b.categoryId,
          new CategoryBucket(
              b.categoryId,
              b.effectiveCapacity,
              b.generalAvailable,
              b.dedicatedByOffer,
              b.held,
              b.sold,
              b.retired,
              b.inTransit));
    }
    Map<String, String> idemStrings = new LinkedHashMap<>();
    for (Map.Entry<String, IdemRecord> e : idempotency.entrySet()) {
      ReservationSnapshot rs = reservations.get(e.getValue().reservationId());
      if (rs != null) {
        idemStrings.put(
            e.getKey(),
            e.getValue().fingerprint()
                + "|"
                + rs.reservationId()
                + "|"
                + rs.epoch()
                + "|"
                + rs.sequence()
                + "|"
                + rs.acceptedAt().toEpochMilli()
                + "|"
                + rs.checkoutDeadline().toEpochMilli()
                + "|"
                + rs.status().name());
      }
    }
    return new LaneStateSnapshot(
        laneKey,
        epoch,
        sequence,
        endHash,
        state,
        immutableBuckets,
        offerPolicies,
        remainingQuotaByOffer,
        customerAllowanceUsed,
        activeGuardsByCustomer,
        permitBindings,
        reservations,
        appliedOps,
        idemStrings,
        Instant.now());
  }

  static InMemoryLaneSlot rebuildShadowFrom(
      LaneStateSnapshot certified,
      long newEpoch,
      String newOwnerInstanceId,
      Map<String, ReservationSnapshot> globalOperations) {
    InMemoryLaneSlot rebuilt =
        new InMemoryLaneSlot(certified.laneKey(), newEpoch, newOwnerInstanceId);
    rebuilt.state = LaneLifecycleState.VERIFYING;
    for (CategoryBucket cb : certified.categoryBuckets().values()) {
      MutableBucket b = new MutableBucket(cb.categoryId(), cb.effectiveCapacity());
      b.generalAvailable = cb.generalAvailable();
      b.dedicatedByOffer.putAll(cb.dedicatedAvailableByOffer());
      b.held = cb.held();
      b.sold = cb.sold();
      b.retired = cb.retired();
      b.inTransit = cb.inTransit();
      b.assertConserved();
      rebuilt.buckets.put(cb.categoryId(), b);
      cb.dedicatedAvailableByOffer()
          .keySet()
          .forEach(o -> rebuilt.offerToCategory.put(o, cb.categoryId()));
    }
    rebuilt.offerPolicies.putAll(certified.offerPolicies());
    certified
        .offerPolicies()
        .values()
        .forEach(
            p -> {
              rebuilt.offerToCategory.put(p.offerId(), p.categoryId());
              if (p.dedicatedAllocation() != null) {
                rebuilt.allocTargetByOffer.put(p.offerId(), p.dedicatedAllocation());
              }
              if (p.quantityCap() != null) {
                rebuilt.quotaTargetByOffer.put(p.offerId(), p.quantityCap());
              }
            });
    rebuilt.remainingQuotaByOffer.putAll(certified.remainingQuotaByOffer());
    rebuilt.customerAllowanceUsed.putAll(certified.customerAllowanceUsed());
    rebuilt.activeGuardsByCustomer.putAll(certified.activeGuardsByCustomer());
    rebuilt.permitBindings.putAll(certified.permitBindings());
    rebuilt.reservations.putAll(certified.reservations());
    rebuilt.appliedOps.putAll(certified.appliedOperations());
    for (ReservationSnapshot rs : certified.reservations().values()) {
      rebuilt.idempotency.put(
          rs.idempotencyKey(), new IdemRecord(rs.canonicalFingerprint(), rs.reservationId()));
      globalOperations.put(rs.operationId(), rs);
    }
    return rebuilt;
  }

  boolean matchesRebuiltExpectation(LaneStateSnapshot expected, long expectedEpoch) {
    if (epoch != expectedEpoch
        || state != LaneLifecycleState.VERIFYING
        || sequence != 0L
        || ackedSequence != 0L
        || !"GENESIS".equals(endHash)
        || buckets.size() != expected.categoryBuckets().size()) {
      return false;
    }
    for (CategoryBucket exp : expected.categoryBuckets().values()) {
      MutableBucket actual = buckets.get(exp.categoryId());
      if (actual == null
          || actual.effectiveCapacity != exp.effectiveCapacity()
          || actual.generalAvailable != exp.generalAvailable()
          || actual.held != exp.held()
          || actual.sold != exp.sold()
          || actual.retired != exp.retired()
          || actual.inTransit != exp.inTransit()
          || !actual.dedicatedByOffer.equals(exp.dedicatedAvailableByOffer())) {
        return false;
      }
    }
    return offerPolicies.equals(expected.offerPolicies())
        && remainingQuotaByOffer.equals(expected.remainingQuotaByOffer())
        && customerAllowanceUsed.equals(expected.customerAllowanceUsed())
        && activeGuardsByCustomer.equals(expected.activeGuardsByCustomer())
        && permitBindings.equals(expected.permitBindings())
        && reservations.equals(expected.reservations());
  }

  static ReservationSnapshot withStatus(ReservationSnapshot snap, ReservationStatus status) {
    return new ReservationSnapshot(
        snap.reservationId(),
        snap.operationId(),
        snap.idempotencyKey(),
        snap.canonicalFingerprint(),
        snap.campaignId(),
        snap.performanceId(),
        snap.customerId(),
        snap.laneId(),
        snap.epoch(),
        snap.sequence(),
        status,
        snap.acceptedAt(),
        snap.checkoutDeadline(),
        snap.lines(),
        snap.permitBindingKey());
  }
}
