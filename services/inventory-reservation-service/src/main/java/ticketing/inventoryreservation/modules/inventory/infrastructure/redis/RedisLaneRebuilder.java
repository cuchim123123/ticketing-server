package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Deterministic Redis shadow state rebuilder ({@code VERIFYING}), independent read-back verifier,
 * and atomic activation flipper.
 */
public final class RedisLaneRebuilder {
  private final RedisClusterConnectionManager connectionManager;
  private final RedisLaneCodec codec;
  private final RedisLaneSnapshotReader snapshotReader;

  public RedisLaneRebuilder(RedisClusterConnectionManager connectionManager, RedisLaneCodec codec) {
    this.connectionManager =
        Objects.requireNonNull(connectionManager, "connectionManager required");
    this.codec = Objects.requireNonNull(codec, "codec required");
    this.snapshotReader = new RedisLaneSnapshotReader(connectionManager, codec);
  }

  public void rebuildShadowLane(
      LaneStateSnapshot certified, long newEpoch, String newOwnerInstanceId, Instant now) {
    Objects.requireNonNull(certified, "certified snapshot required");
    Objects.requireNonNull(newOwnerInstanceId, "newOwnerInstanceId required");
    connectionManager.refreshTopologyForRecovery();
    connectionManager.unpinLane(certified.laneKey());

    String tag = RedisLaneKeySpace.hashTag(certified.laneKey());
    RedisAdvancedClusterCommands<String, String> sync = connectionManager.sync();
    sync.del(RedisLaneKeySpace.allLaneKeys(tag));

    Map<String, String> capMap = new LinkedHashMap<>();
    Map<String, String> genMap = new LinkedHashMap<>();
    Map<String, String> dedMap = new LinkedHashMap<>();
    Map<String, String> heldMap = new LinkedHashMap<>();
    Map<String, String> soldMap = new LinkedHashMap<>();
    Map<String, String> retMap = new LinkedHashMap<>();
    Map<String, String> trMap = new LinkedHashMap<>();
    Map<String, String> offerCatMap = new LinkedHashMap<>();

    for (CategoryBucket b : certified.categoryBuckets().values()) {
      String c = b.categoryId().toString();
      capMap.put(c, Integer.toString(b.effectiveCapacity()));
      genMap.put(c, Integer.toString(b.generalAvailable()));
      heldMap.put(c, Integer.toString(b.held()));
      soldMap.put(c, Integer.toString(b.sold()));
      retMap.put(c, Integer.toString(b.retired()));
      trMap.put(c, Integer.toString(b.inTransit()));
      for (Map.Entry<UUID, Integer> ded : b.dedicatedAvailableByOffer().entrySet()) {
        dedMap.put(ded.getKey().toString(), Integer.toString(ded.getValue()));
        offerCatMap.put(ded.getKey().toString(), c);
      }
    }
    hsetIfNotEmpty(sync, RedisLaneKeySpace.capacity(tag), capMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.general(tag), genMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.dedicated(tag), dedMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.held(tag), heldMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.sold(tag), soldMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.retired(tag), retMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.transit(tag), trMap);

    Map<String, String> polMap = new LinkedHashMap<>();
    Map<String, String> allocTargetMap = new LinkedHashMap<>();
    Map<String, String> quotaTargetMap = new LinkedHashMap<>();
    for (OfferPolicy p : certified.offerPolicies().values()) {
      polMap.put(p.offerId().toString(), codec.toJson(p));
      offerCatMap.put(p.offerId().toString(), p.categoryId().toString());
      if (p.dedicatedAllocation() != null) {
        allocTargetMap.put(p.offerId().toString(), Integer.toString(p.dedicatedAllocation()));
      }
      if (p.quantityCap() != null) {
        quotaTargetMap.put(p.offerId().toString(), Integer.toString(p.quantityCap()));
      }
    }
    hsetIfNotEmpty(sync, RedisLaneKeySpace.policies(tag), polMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.offerCat(tag), offerCatMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.allocTarget(tag), allocTargetMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.quotaTarget(tag), quotaTargetMap);

    Map<String, String> quotaMap = new LinkedHashMap<>();
    for (Map.Entry<UUID, Integer> q : certified.remainingQuotaByOffer().entrySet()) {
      quotaMap.put(
          q.getKey().toString(),
          q.getValue() == null ? "UNBOUNDED" : Integer.toString(q.getValue()));
    }
    hsetIfNotEmpty(sync, RedisLaneKeySpace.quota(tag), quotaMap);

    Map<String, String> allowMap = new LinkedHashMap<>();
    certified.customerAllowanceUsed().forEach((k, v) -> allowMap.put(k, Integer.toString(v)));
    hsetIfNotEmpty(sync, RedisLaneKeySpace.allowance(tag), allowMap);

    Map<String, String> guardMap = new LinkedHashMap<>();
    certified.activeGuardsByCustomer().forEach((k, v) -> guardMap.put(k.toString(), v.toString()));
    hsetIfNotEmpty(sync, RedisLaneKeySpace.guard(tag), guardMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.permits(tag), certified.permitBindings());

    Map<String, String> resSummary = new LinkedHashMap<>();
    Map<String, String> resDetail = new LinkedHashMap<>();
    Map<String, String> idemMap = new LinkedHashMap<>(certified.idempotencyRecords());
    for (ReservationSnapshot r : certified.reservations().values()) {
      String summary =
          r.reservationId()
              + "|"
              + r.epoch()
              + "|"
              + r.sequence()
              + "|"
              + r.acceptedAt().toEpochMilli()
              + "|"
              + r.checkoutDeadline().toEpochMilli()
              + "|"
              + r.status().name();
      resSummary.put(r.reservationId().toString(), summary);
      resDetail.put(r.reservationId().toString(), codec.encodeReservationSnapshot(r));
      idemMap.putIfAbsent(r.idempotencyKey(), r.canonicalFingerprint() + "|" + summary);
    }
    hsetIfNotEmpty(sync, RedisLaneKeySpace.reservations(tag), resSummary);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.resDetail(tag), resDetail);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.idem(tag), idemMap);
    hsetIfNotEmpty(sync, RedisLaneKeySpace.ops(tag), certified.appliedOperations());

    Map<String, String> meta = new LinkedHashMap<>();
    meta.put("status", LaneLifecycleState.VERIFYING.name());
    meta.put("epoch", Long.toString(newEpoch));
    meta.put("owner", newOwnerInstanceId);
    meta.put("seq", "0");
    meta.put("ackedSeq", "0");
    meta.put("priorHash", "GENESIS");
    meta.put("endHash", "GENESIS");
    meta.put("updatedAt", Long.toString(now.toEpochMilli()));
    sync.hset(RedisLaneKeySpace.meta(tag), meta);

    String laneCountKey = RedisLaneKeySpace.laneCountKey(certified.laneKey().performanceId());
    String existingCount = sync.get(laneCountKey);
    int minCount = certified.laneKey().laneId() + 1;
    if (existingCount == null || Integer.parseInt(existingCount) < minCount) {
      sync.set(laneCountKey, Integer.toString(minCount));
    }
  }

  public boolean verifyRebuiltLane(LaneStateSnapshot expected, long expectedEpoch) {
    Optional<LaneStateSnapshot> actualOpt = readLaneSnapshot(expected.laneKey(), true);
    if (actualOpt.isEmpty()) {
      return false;
    }
    LaneStateSnapshot actual = actualOpt.get();
    if (actual.epoch() != expectedEpoch
        || actual.state() != LaneLifecycleState.VERIFYING
        || actual.sequence() != 0L
        || !actual.categoryBuckets().equals(expected.categoryBuckets())
        || !actual.offerPolicies().equals(expected.offerPolicies())
        || !actual.remainingQuotaByOffer().equals(expected.remainingQuotaByOffer())
        || !actual.customerAllowanceUsed().equals(expected.customerAllowanceUsed())
        || !actual.activeGuardsByCustomer().equals(expected.activeGuardsByCustomer())
        || !actual.permitBindings().equals(expected.permitBindings())
        || !actual.appliedOperations().equals(expected.appliedOperations())
        || !actual.idempotencyRecords().equals(expected.idempotencyRecords())
        || actual.reservations().size() != expected.reservations().size()) {
      return false;
    }
    Long pendingOutbox =
        connectionManager
            .sync()
            .hlen(RedisLaneKeySpace.outbox(RedisLaneKeySpace.hashTag(expected.laneKey())));
    if (pendingOutbox != null && pendingOutbox > 0L) {
      return false;
    }
    for (var entry : expected.reservations().entrySet()) {
      ReservationSnapshot a = actual.reservations().get(entry.getKey());
      if (a == null || !a.equals(entry.getValue())) {
        return false;
      }
    }
    for (CategoryBucket b : actual.categoryBuckets().values()) {
      CategoryBucket.assertConserved(
          b.categoryId(),
          b.effectiveCapacity(),
          b.generalAvailable(),
          b.dedicatedAvailableByOffer(),
          b.held(),
          b.sold(),
          b.retired(),
          b.inTransit());
    }
    return true;
  }

  public void activateRebuiltLane(
      LaneKey laneKey, long expectedEpoch, String newOwnerInstanceId, Instant now) {
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    RedisAdvancedClusterCommands<String, String> sync = connectionManager.sync();
    String curEpoch = sync.hget(RedisLaneKeySpace.meta(tag), "epoch");
    String curStatus = sync.hget(RedisLaneKeySpace.meta(tag), "status");
    if (curEpoch == null
        || Long.parseLong(curEpoch) != expectedEpoch
        || !LaneLifecycleState.VERIFYING.name().equals(curStatus)) {
      throw new IllegalStateException(
          "Cannot activate unverified shadow lane " + laneKey.fifoGroupId());
    }
    sync.hset(
        RedisLaneKeySpace.meta(tag),
        Map.of(
            "status",
            LaneLifecycleState.ACTIVE.name(),
            "owner",
            newOwnerInstanceId,
            "updatedAt",
            Long.toString(now.toEpochMilli())));
    connectionManager.verifyPrimaryPinned(laneKey, expectedEpoch);
  }

  public Optional<LaneStateSnapshot> readLaneSnapshot(
      LaneKey laneKey, boolean includeReservations) {
    return snapshotReader.readLaneSnapshot(laneKey, includeReservations);
  }

  private static void hsetIfNotEmpty(
      RedisAdvancedClusterCommands<String, String> sync, String key, Map<String, String> map) {
    if (!map.isEmpty()) {
      sync.hset(key, map);
    }
  }
}
