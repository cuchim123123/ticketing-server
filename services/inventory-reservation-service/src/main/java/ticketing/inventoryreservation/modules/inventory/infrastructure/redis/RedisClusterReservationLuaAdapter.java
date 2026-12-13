package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import static ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaResponseParser.checkLuaError;
import static ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaResponseParser.parseStandardReceipt;
import static ticketing.inventoryreservation.modules.inventory.infrastructure.redis.RedisLuaResponseParser.toArray;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.models.LuaReserveExecution;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.policies.BasketDemandPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationLine;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;

/**
 * Redis Cluster Lua adapter for hot-path reservation acceptance and post-reservation lifecycle
 * mutations (commit, release, guard finalization, and post-commit restore/retire).
 */
final class RedisClusterReservationLuaAdapter {
  private final RedisClusterConnectionManager connectionManager;
  private final RedisLuaScriptExecutor scriptExecutor;
  private final RedisLaneCodec codec;
  private final RedisLaneLocalCache localCache;
  private final HashPort hashPort;

  RedisClusterReservationLuaAdapter(
      RedisClusterConnectionManager connectionManager,
      RedisLuaScriptExecutor scriptExecutor,
      RedisLaneCodec codec,
      RedisLaneLocalCache localCache,
      HashPort hashPort) {
    this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager");
    this.scriptExecutor = Objects.requireNonNull(scriptExecutor, "scriptExecutor");
    this.codec = Objects.requireNonNull(codec, "codec");
    this.localCache = Objects.requireNonNull(localCache, "localCache");
    this.hashPort = Objects.requireNonNull(hashPort, "hashPort");
  }

  LuaReserveExecution executeReserveAndFreeze(
      LaneKey laneKey,
      LaneLease lease,
      UUID customerId,
      UUID campaignId,
      String idempotencyKey,
      String canonicalFingerprint,
      String operationId,
      UUID candidateReservationId,
      List<RequestedItem> items,
      Instant authLeaseExpiresAt,
      String permitBindingKey,
      Instant permitExpiresAt,
      Set<String> verifiedCallerGroups,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, lease.epoch());
    String tag = RedisLaneKeySpace.hashTag(laneKey);

    Map<UUID, OfferPolicy> policies = localCache.resolvePolicies(laneKey, lease.epoch(), items);
    List<BasketDemandPolicy.LineRequest> lineReqs =
        items.stream()
            .map(
                i ->
                    new BasketDemandPolicy.LineRequest(i.offerId(), i.offerVersion(), i.quantity()))
            .toList();
    BasketDemandPolicy.AggregatedBasket basket =
        BasketDemandPolicy.aggregate(campaignId, laneKey.performanceId(), lineReqs, policies);
    basket.assertCallerEligible(verifiedCallerGroups);

    List<ReservationLine> lines = new ArrayList<>(items.size());
    for (RequestedItem item : items) {
      OfferPolicy p = policies.get(item.offerId());
      lines.add(
          new ReservationLine(
              p.offerId(),
              p.categoryId(),
              item.quantity(),
              p.priceMinorUnits(),
              p.currency(),
              p.sourceType()));
    }

    Instant checkoutDeadline = now.plusSeconds(basket.tightestCheckoutDurationSeconds());
    ReservationSnapshot template =
        new ReservationSnapshot(
            candidateReservationId,
            operationId,
            idempotencyKey,
            canonicalFingerprint,
            campaignId,
            laneKey.performanceId(),
            customerId,
            laneKey.laneId(),
            lease.epoch(),
            1L,
            ReservationStatus.PROVISIONAL,
            now,
            checkoutDeadline,
            lines,
            basket.requiresPermit() ? permitBindingKey : null);
    String templateJson = codec.encodeReservationSnapshot(template);
    String payloadHash = hashPort.sha256Hex("RESERVE:" + operationId + ":" + canonicalFingerprint);
    long effectiveAuthExpMs =
        authLeaseExpiresAt == null
            ? lease.leaseNotAfter().toEpochMilli()
            : authLeaseExpiresAt.toEpochMilli();

    List<String> args = new ArrayList<>(23 + items.size() * 5);
    args.add(Long.toString(lease.epoch()));
    args.add(lease.ownerInstanceId());
    args.add(Long.toString(now.toEpochMilli()));
    args.add(Long.toString(lease.leaseNotAfter().toEpochMilli()));
    args.add(Long.toString(basket.latestStartsAt().toEpochMilli()));
    args.add(Long.toString(basket.earliestEndsAt().toEpochMilli()));
    args.add(Long.toString(basket.earliestLastSellableAt().toEpochMilli()));
    args.add(Long.toString(basket.earliestCheckInClosesAt().toEpochMilli()));
    args.add(Long.toString(basket.tightestCheckoutDurationSeconds() * 1000L));
    args.add(Long.toString(effectiveAuthExpMs));
    args.add(basket.requiresPermit() ? "1" : "0");
    args.add(permitBindingKey == null ? "" : permitBindingKey);
    args.add(permitExpiresAt == null ? "" : Long.toString(permitExpiresAt.toEpochMilli()));
    args.add(customerId.toString());
    args.add(campaignId.toString());
    args.add(Integer.toString(basket.tightestCampaignCustomerLimit()));
    args.add(Integer.toString(basket.tightestPerformanceCustomerLimit()));
    args.add(idempotencyKey);
    args.add(canonicalFingerprint);
    args.add(candidateReservationId.toString());
    args.add(operationId);
    args.add(payloadHash);
    args.add(templateJson);
    for (int i = 0; i < lines.size(); i++) {
      ReservationLine ln = lines.get(i);
      args.add(ln.offerId().toString());
      args.add(ln.categoryId().toString());
      args.add(ln.sourceType().name());
      args.add(Integer.toString(ln.quantity()));
      args.add(Long.toString(items.get(i).offerVersion()));
    }

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.general(tag),
      RedisLaneKeySpace.dedicated(tag),
      RedisLaneKeySpace.held(tag),
      RedisLaneKeySpace.quota(tag),
      RedisLaneKeySpace.allowance(tag),
      RedisLaneKeySpace.guard(tag),
      RedisLaneKeySpace.permits(tag),
      RedisLaneKeySpace.idem(tag),
      RedisLaneKeySpace.reservations(tag),
      RedisLaneKeySpace.resDetail(tag),
      RedisLaneKeySpace.outbox(tag),
      RedisLaneKeySpace.seqRes(tag),
      RedisLaneKeySpace.policies(tag)
    };
    List<String> res = scriptExecutor.execute("reserve.lua", keys, toArray(args));
    if (res.size() >= 2 && "ERR".equals(res.get(0)) && "STALE_OFFER_VERSION".equals(res.get(1))) {
      localCache.invalidateLane(laneKey);
    }
    checkLuaError(res);

    if ("REPLAY".equals(res.get(1))) {
      String detailJson = res.get(3);
      long ackedSeq = Long.parseLong(res.get(4));
      if (detailJson == null || detailJson.isBlank()) {
        throw new InventoryDomainException(
            InventoryErrorCode.RESERVATION_NOT_FOUND,
            "Replayed reservation detail missing for idempotencyKey=" + idempotencyKey);
      }
      ReservationSnapshot existing = codec.fromJson(detailJson, ReservationSnapshot.class);
      localCache.indexRecentOperation(existing.operationId(), laneKey, existing.reservationId());
      boolean alreadyAcked =
          (existing.epoch() < lease.epoch() || existing.sequence() <= ackedSeq)
              && existing.status() != ReservationStatus.PROVISIONAL;
      return new LuaReserveExecution(
          true, alreadyAcked, existing.epoch(), existing.sequence(), existing);
    }

    long resEpoch = Long.parseLong(res.get(3));
    long seq = Long.parseLong(res.get(4));
    ReservationSnapshot created = codec.fromJson(res.get(9), ReservationSnapshot.class);
    localCache.indexRecentOperation(created.operationId(), laneKey, created.reservationId());
    return new LuaReserveExecution(false, false, resEpoch, seq, created);
  }

  LaneMutationReceipt executeCommit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    ReservationSnapshot resSnap = requireReservation(laneKey, reservationId);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String payloadHash = hashPort.sha256Hex("COMMIT:" + operationId + ":" + reservationId);

    List<String> args = new ArrayList<>(6 + resSnap.lines().size() * 2);
    args.add(Long.toString(epoch));
    args.add(ownerInstanceId);
    args.add(Long.toString(now.toEpochMilli()));
    args.add(operationId);
    args.add(reservationId.toString());
    args.add(payloadHash);
    for (ReservationLine ln : resSnap.lines()) {
      args.add(ln.categoryId().toString());
      args.add(Integer.toString(ln.quantity()));
    }

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.held(tag),
      RedisLaneKeySpace.sold(tag),
      RedisLaneKeySpace.reservations(tag),
      RedisLaneKeySpace.resDetail(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag)
    };
    return parseStandardReceipt(laneKey, scriptExecutor.execute("commit.lua", keys, toArray(args)));
  }

  LaneMutationReceipt executeRelease(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      String releaseAuthorizationId,
      boolean stillSellable,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    ReservationSnapshot resSnap = requireReservation(laneKey, reservationId);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String payloadHash =
        hashPort.sha256Hex(
            "RELEASE:" + operationId + ":" + reservationId + ":" + releaseAuthorizationId);

    List<String> args = new ArrayList<>(10 + resSnap.lines().size() * 4);
    args.add(Long.toString(epoch));
    args.add(ownerInstanceId);
    args.add(Long.toString(now.toEpochMilli()));
    args.add(operationId);
    args.add(reservationId.toString());
    args.add(releaseAuthorizationId == null ? "" : releaseAuthorizationId);
    args.add(stillSellable ? "1" : "0");
    args.add(resSnap.customerId().toString());
    args.add(resSnap.campaignId().toString());
    args.add(payloadHash);
    appendLineRestoreArgs(args, resSnap.lines());

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.general(tag),
      RedisLaneKeySpace.dedicated(tag),
      RedisLaneKeySpace.held(tag),
      RedisLaneKeySpace.retired(tag),
      RedisLaneKeySpace.quota(tag),
      RedisLaneKeySpace.allowance(tag),
      RedisLaneKeySpace.guard(tag),
      RedisLaneKeySpace.reservations(tag),
      RedisLaneKeySpace.resDetail(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag),
      RedisLaneKeySpace.policies(tag)
    };
    return parseStandardReceipt(
        laneKey, scriptExecutor.execute("release.lua", keys, toArray(args)));
  }

  LaneMutationReceipt executeFinalizeGuard(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID customerId,
      UUID reservationId,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String detailJson = codec.encodeFinalizeGuardDetail(customerId, reservationId);
    String payloadHash = hashPort.sha256Hex("FGUARD:" + operationId + ":" + reservationId);

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.guard(tag),
      RedisLaneKeySpace.reservations(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag)
    };
    return parseStandardReceipt(
        laneKey,
        scriptExecutor.execute(
            "finalize_guard.lua",
            keys,
            Long.toString(epoch),
            ownerInstanceId,
            Long.toString(now.toEpochMilli()),
            operationId,
            customerId.toString(),
            reservationId.toString(),
            payloadHash,
            detailJson));
  }

  LaneMutationReceipt executeRestoreOrRetire(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      boolean eligibleForResale,
      Instant now) {
    connectionManager.verifyPrimaryPinned(laneKey, epoch);
    ReservationSnapshot resSnap = requireReservation(laneKey, reservationId);
    String tag = RedisLaneKeySpace.hashTag(laneKey);
    String payloadHash =
        hashPort.sha256Hex(
            "RESTORE:" + operationId + ":" + reservationId + ":" + eligibleForResale);

    List<String> args = new ArrayList<>(9 + resSnap.lines().size() * 4);
    args.add(Long.toString(epoch));
    args.add(ownerInstanceId);
    args.add(Long.toString(now.toEpochMilli()));
    args.add(operationId);
    args.add(reservationId.toString());
    args.add(eligibleForResale ? "1" : "0");
    args.add(resSnap.customerId().toString());
    args.add(resSnap.campaignId().toString());
    args.add(payloadHash);
    appendLineRestoreArgs(args, resSnap.lines());

    String[] keys = {
      RedisLaneKeySpace.meta(tag),
      RedisLaneKeySpace.general(tag),
      RedisLaneKeySpace.dedicated(tag),
      RedisLaneKeySpace.sold(tag),
      RedisLaneKeySpace.retired(tag),
      RedisLaneKeySpace.quota(tag),
      RedisLaneKeySpace.allowance(tag),
      RedisLaneKeySpace.reservations(tag),
      RedisLaneKeySpace.resDetail(tag),
      RedisLaneKeySpace.ops(tag),
      RedisLaneKeySpace.outbox(tag),
      RedisLaneKeySpace.policies(tag)
    };
    return parseStandardReceipt(
        laneKey, scriptExecutor.execute("restore_or_retire.lua", keys, toArray(args)));
  }

  Optional<ReservationSnapshot> findReservation(LaneKey laneKey, UUID reservationId) {
    String json =
        connectionManager
            .sync()
            .hget(
                RedisLaneKeySpace.resDetail(RedisLaneKeySpace.hashTag(laneKey)),
                reservationId.toString());
    return json == null
        ? Optional.empty()
        : Optional.of(codec.fromJson(json, ReservationSnapshot.class));
  }

  private ReservationSnapshot requireReservation(LaneKey laneKey, UUID reservationId) {
    return findReservation(laneKey, reservationId)
        .orElseThrow(
            () ->
                new InventoryDomainException(
                    InventoryErrorCode.RESERVATION_NOT_FOUND,
                    "Reservation not found on lane "
                        + laneKey.fifoGroupId()
                        + ": "
                        + reservationId));
  }

  private static void appendLineRestoreArgs(List<String> args, List<ReservationLine> lines) {
    for (ReservationLine ln : lines) {
      args.add(ln.offerId().toString());
      args.add(ln.categoryId().toString());
      args.add(ln.sourceType().name());
      args.add(Integer.toString(ln.quantity()));
    }
  }
}
