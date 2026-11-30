package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.LuaReserveExecution;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.policies.CutoffPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationLine;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;

/**
 * Thread-safe per-lane atomic engine implementing exact Redis Cluster Lua script semantics (ADR-01
 * + ADR-02) with strict single-lane synchronization matching single-threaded Redis shard execution.
 * Used for standalone local mode, concurrency stress tests, and ADR-01 fault injection.
 */
public final class InMemoryLuaLaneEngine implements InventoryLaneEnginePort {
  private final HashPort hashPort;
  private final Map<LaneKey, LaneSlot> lanes = new ConcurrentHashMap<>();
  private final Map<LaneKey, ReentrantLock> laneOrderLocks = new ConcurrentHashMap<>();
  private final Map<UUID, Integer> performanceLaneCounts = new ConcurrentHashMap<>();
  private final Map<String, ReservationSnapshot> globalOperations = new ConcurrentHashMap<>();

  public InMemoryLuaLaneEngine(HashPort hashPort) {
    this.hashPort = Objects.requireNonNull(hashPort, "hashPort required");
  }

  @Override
  public <T> T executeSerialized(LaneKey laneKey, Supplier<T> action) {
    ReentrantLock lock = laneOrderLocks.computeIfAbsent(laneKey, k -> new ReentrantLock());
    lock.lock();
    try {
      return action.get();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public Optional<MutationBatch> initializeCapacity(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      Map<UUID, Integer> initialGeneralByCategory,
      Instant now) {
    LaneSlot slot = lanes.computeIfAbsent(laneKey, k -> new LaneSlot(laneKey, epoch));
    synchronized (slot) {
      if (slot.appliedOps.containsKey(operationId)) {
        return Optional.empty();
      }
      if (slot.state != LaneLifecycleState.ACTIVE || slot.epoch != epoch) {
        throw new InventoryDomainException(
            InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, "Lane not active for epoch " + epoch);
      }
      for (Map.Entry<UUID, Integer> e : initialGeneralByCategory.entrySet()) {
        if (e.getValue() == null || e.getValue() < 0) {
          throw new InventoryDomainException(
              InventoryErrorCode.CONSERVATION_VIOLATION, "Negative capacity");
        }
        slot.buckets.put(e.getKey(), new MutableBucket(e.getKey(), e.getValue()));
      }
      performanceLaneCounts.merge(laneKey.performanceId(), laneKey.laneId() + 1, Math::max);
      MutationRecord rec =
          slot.appendMutation(
              operationId,
              MutationType.INIT_CAPACITY,
              hashPort,
              "INIT:" + operationId,
              now,
              null,
              "{\"op\":\"" + operationId + "\"}");
      slot.appliedOps.put(operationId, "APPLIED");
      return Optional.of(slot.freezeBatch(ownerInstanceId, List.of(rec), hashPort));
    }
  }

  @Override
  public Optional<MutationBatch> prepareDedicatedAllocation(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID categoryId,
      UUID offerId,
      int dedicatedDelta,
      Integer quantityCap,
      Instant now) {
    LaneSlot slot = requireActiveSlot(laneKey, epoch);
    synchronized (slot) {
      if (slot.appliedOps.containsKey(operationId)) {
        return Optional.empty();
      }
      MutableBucket bucket = slot.buckets.get(categoryId);
      if (bucket == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.INVALID_REQUEST, "Unknown category " + categoryId);
      }
      if (dedicatedDelta > 0) {
        if (bucket.general < dedicatedDelta) {
          throw new InventoryDomainException(
              InventoryErrorCode.INSUFFICIENT_STOCK,
              "Insufficient general stock in lane for dedicated allocation");
        }
        bucket.general -= dedicatedDelta;
        bucket.dedicated.merge(offerId, dedicatedDelta, Integer::sum);
      } else if (dedicatedDelta < 0) {
        int reclaim = -dedicatedDelta;
        int availD = bucket.dedicated.getOrDefault(offerId, 0);
        if (availD < reclaim) {
          throw new InventoryDomainException(
              InventoryErrorCode.INSUFFICIENT_STOCK, "Insufficient dedicated stock to reclaim");
        }
        bucket.dedicated.put(offerId, availD - reclaim);
        bucket.general += reclaim;
      }
      if (quantityCap != null) {
        if (quantityCap < 0) {
          throw new InventoryDomainException(InventoryErrorCode.INVALID_REQUEST, "Negative cap");
        }
        slot.remainingQuota.put(offerId, quantityCap);
      } else {
        slot.remainingQuota.remove(offerId);
      }
      bucket.assertConserved();
      MutationRecord rec =
          slot.appendMutation(
              operationId,
              MutationType.PREPARE_ALLOCATION,
              hashPort,
              "PREP:" + operationId + ":" + offerId + ":" + dedicatedDelta,
              now,
              null,
              "{\"offerId\":\"" + offerId + "\",\"dedicatedDelta\":" + dedicatedDelta + "}");
      slot.appliedOps.put(operationId, "PREPARED");
      return Optional.of(slot.freezeBatch(ownerInstanceId, List.of(rec), hashPort));
    }
  }

  @Override
  public Optional<MutationBatch> activateOfferPolicy(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      OfferPolicy policy,
      Instant now) {
    LaneSlot slot = requireActiveSlot(laneKey, epoch);
    synchronized (slot) {
      if (slot.appliedOps.containsKey(operationId)) {
        return Optional.empty();
      }
      slot.policies.put(policy.offerId(), policy);
      if (policy.quantityCap() != null && !slot.remainingQuota.containsKey(policy.offerId())) {
        slot.remainingQuota.put(policy.offerId(), policy.quantityCap());
      }
      MutationRecord rec =
          slot.appendMutation(
              operationId,
              MutationType.ACTIVATE_POLICY,
              hashPort,
              "ACT:" + operationId + ":" + policy.offerId() + ":" + policy.offerVersion(),
              now,
              null,
              "{\"offerId\":\"" + policy.offerId() + "\",\"ver\":" + policy.offerVersion() + "}");
      slot.appliedOps.put(operationId, "ACTIVE");
      return Optional.of(slot.freezeBatch(ownerInstanceId, List.of(rec), hashPort));
    }
  }

  @Override
  public Optional<MutationBatch> closeCampaign(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID campaignId,
      Instant now) {
    LaneSlot slot = requireActiveSlot(laneKey, epoch);
    synchronized (slot) {
      if (slot.appliedOps.containsKey(operationId)) {
        return Optional.empty();
      }
      int reclaimed = 0;
      for (Map.Entry<UUID, OfferPolicy> e : new ArrayList<>(slot.policies.entrySet())) {
        OfferPolicy p = e.getValue();
        if (p.campaignId().equals(campaignId)) {
          slot.policies.put(
              p.offerId(),
              new OfferPolicy(
                  p.offerId(),
                  p.campaignId(),
                  p.performanceId(),
                  p.categoryId(),
                  p.offerVersion(),
                  p.priceMinorUnits(),
                  p.currency(),
                  p.sourceType(),
                  p.quantityCap(),
                  p.startsAt(),
                  p.endsAt(),
                  p.lastSellableAt(),
                  p.checkInClosesAt(),
                  p.checkoutDurationSeconds(),
                  p.customerLimit(),
                  p.requiresPermit(),
                  false));
          MutableBucket b = slot.buckets.get(p.categoryId());
          if (b != null) {
            int d = b.dedicated.getOrDefault(p.offerId(), 0);
            if (d > 0) {
              b.dedicated.put(p.offerId(), 0);
              b.general += d;
              reclaimed += d;
              b.assertConserved();
            }
          }
        }
      }
      MutationRecord rec =
          slot.appendMutation(
              operationId,
              MutationType.CLOSE_CAMPAIGN,
              hashPort,
              "CLOSE:" + operationId + ":" + campaignId + ":" + reclaimed,
              now,
              null,
              "{\"campaignId\":\"" + campaignId + "\",\"reclaimed\":" + reclaimed + "}");
      slot.appliedOps.put(operationId, "CLOSED:" + reclaimed);
      return Optional.of(slot.freezeBatch(ownerInstanceId, List.of(rec), hashPort));
    }
  }

  @Override
  public LuaReserveExecution executeReserveAndFreeze(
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
      Instant now) {
    LaneSlot slot = requireActiveSlot(laneKey, lease.epoch());
    synchronized (slot) {
      // 1. Idempotency replay / incompatible fingerprint conflict (preserves original frozen
      // deadline!)
      UUID existingResId = slot.idemToReservation.get(idempotencyKey);
      if (existingResId != null) {
        ReservationSnapshot existing = slot.reservations.get(existingResId);
        if (!existing.canonicalFingerprint().equals(canonicalFingerprint)) {
          throw new InventoryDomainException(
              InventoryErrorCode.IDEMPOTENCY_CONFLICT,
              "Idempotency-Key reused with incompatible reservation intent");
        }
        MutationBatch unacked = slot.unackedBatches.get(existing.sequence());
        return new LuaReserveExecution(true, existing, Optional.ofNullable(unacked));
      }

      // 2. One unresolved reservation guard per (customer, performance)
      if (slot.activeGuards.containsKey(customerId)) {
        throw new InventoryDomainException(
            InventoryErrorCode.UNRESOLVED_RESERVATION_EXISTS,
            "Customer already has an unresolved reservation for this performance");
      }

      // 3. Multi-category all-or-none pre-validation (ZERO writes before all checks pass!)
      List<ValidatedLine> validated = new ArrayList<>();
      int totalQty = 0;
      int customerLimit = Integer.MAX_VALUE;
      Instant frozenDeadline = null;
      boolean requiresPermit = false;

      for (RequestedItem req : items) {
        OfferPolicy policy = slot.policies.get(req.offerId());
        if (policy == null || !policy.campaignId().equals(campaignId) || !policy.active()) {
          throw new InventoryDomainException(
              InventoryErrorCode.SALES_WINDOW_CLOSED,
              "Offer is not active in effective campaign policy: " + req.offerId());
        }
        if (policy.offerVersion() != req.offerVersion()) {
          throw new InventoryDomainException(
              InventoryErrorCode.STALE_OFFER_VERSION,
              "Offer version mismatch for " + req.offerId());
        }
        Instant lineDeadline =
            CutoffPolicy.computeFrozenCheckoutDeadline(
                policy, now, lease.leaseNotAfter(), authLeaseExpiresAt, permitExpiresAt);
        frozenDeadline =
            frozenDeadline == null || lineDeadline.isBefore(frozenDeadline)
                ? lineDeadline
                : frozenDeadline;
        customerLimit = Math.min(customerLimit, policy.customerLimit());
        requiresPermit = requiresPermit || policy.requiresPermit();

        MutableBucket bucket = slot.buckets.get(policy.categoryId());
        if (bucket == null) {
          throw new InventoryDomainException(
              InventoryErrorCode.INSUFFICIENT_STOCK, "Category bucket unavailable");
        }
        int avail =
            policy.sourceType() == InventorySourceType.GENERAL
                ? bucket.general
                : bucket.dedicated.getOrDefault(policy.offerId(), 0);
        if (avail < req.quantity()) {
          throw new InventoryDomainException(
              InventoryErrorCode.INSUFFICIENT_STOCK,
              "Insufficient " + policy.sourceType() + " stock for offer " + policy.offerId());
        }
        Integer remQuota = slot.remainingQuota.get(policy.offerId());
        if (remQuota != null && remQuota < req.quantity()) {
          throw new InventoryDomainException(
              InventoryErrorCode.OFFER_CAP_EXCEEDED,
              "Offer cap exceeded for offer " + policy.offerId());
        }
        totalQty += req.quantity();
        validated.add(new ValidatedLine(policy, bucket, req.quantity()));
      }

      String allowKey = campaignId + ":" + customerId;
      int used = slot.customerAllowanceUsed.getOrDefault(allowKey, 0);
      if (used + totalQty > customerLimit) {
        throw new InventoryDomainException(
            InventoryErrorCode.CUSTOMER_LIMIT_EXCEEDED,
            "Per-customer campaign ticket limit exceeded");
      }

      if (requiresPermit) {
        if (permitBindingKey == null
            || !"ACTIVE".equals(slot.permitBindings.get(permitBindingKey))) {
          throw new InventoryDomainException(
              InventoryErrorCode.PERMIT_REQUIRED_OR_INVALID,
              "Valid active grant binding required for controlled admission");
        }
      }

      // 4. All checks passed -> apply atomic conserved mutations
      List<ReservationLine> lines = new ArrayList<>();
      for (ValidatedLine vl : validated) {
        if (vl.policy.sourceType() == InventorySourceType.GENERAL) {
          vl.bucket.general -= vl.qty;
        } else {
          vl.bucket.dedicated.merge(vl.policy.offerId(), -vl.qty, Integer::sum);
        }
        vl.bucket.held += vl.qty;
        vl.bucket.assertConserved();
        Integer remQuota = slot.remainingQuota.get(vl.policy.offerId());
        if (remQuota != null) {
          slot.remainingQuota.put(vl.policy.offerId(), remQuota - vl.qty);
        }
        lines.add(
            new ReservationLine(
                vl.policy.offerId(),
                vl.policy.categoryId(),
                vl.qty,
                vl.policy.priceMinorUnits(),
                vl.policy.currency(),
                vl.policy.sourceType()));
      }

      slot.customerAllowanceUsed.put(allowKey, used + totalQty);
      slot.activeGuards.put(customerId, candidateReservationId);
      if (requiresPermit) {
        slot.permitBindings.put(permitBindingKey, "CONSUMED:" + candidateReservationId);
      }

      MutationRecord rec =
          slot.appendMutation(
              operationId,
              MutationType.RESERVE,
              hashPort,
              "RES:" + candidateReservationId + ":" + canonicalFingerprint,
              now,
              candidateReservationId,
              "{\"reservationId\":\""
                  + candidateReservationId
                  + "\",\"customerId\":\""
                  + customerId
                  + "\",\"deadline\":\""
                  + frozenDeadline
                  + "\"}");

      ReservationSnapshot res =
          new ReservationSnapshot(
              candidateReservationId,
              operationId,
              idempotencyKey,
              canonicalFingerprint,
              campaignId,
              laneKey.performanceId(),
              customerId,
              laneKey.laneId(),
              slot.epoch,
              rec.sequence(),
              ReservationStatus.PROVISIONAL,
              now,
              frozenDeadline,
              lines);
      slot.reservations.put(candidateReservationId, res);
      slot.idemToReservation.put(idempotencyKey, candidateReservationId);
      globalOperations.put(operationId, res);

      MutationBatch batch = slot.freezeBatch(lease.ownerInstanceId(), List.of(rec), hashPort);
      slot.unackedBatches.put(rec.sequence(), batch);
      return new LuaReserveExecution(false, res, Optional.of(batch));
    }
  }

  @Override
  public Optional<MutationBatch> executeCommit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      Instant now) {
    LaneSlot slot = requireActiveSlot(laneKey, epoch);
    synchronized (slot) {
      if (slot.appliedOps.containsKey(operationId)) {
        return Optional.empty();
      }
      ReservationSnapshot res = slot.reservations.get(reservationId);
      if (res == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.RESERVATION_NOT_FOUND, "Reservation not found: " + reservationId);
      }
      if (res.status() == ReservationStatus.COMMITTED) {
        return Optional.empty();
      }
      if (res.status() == ReservationStatus.RELEASED) {
        throw new InventoryDomainException(
            InventoryErrorCode.EXCLUSIVE_STATE_CONFLICT,
            "Cannot commit already RELEASED reservation " + reservationId);
      }
      for (ReservationLine line : res.lines()) {
        MutableBucket b = slot.buckets.get(line.categoryId());
        if (b == null || b.held < line.quantity()) {
          throw new InventoryDomainException(
              InventoryErrorCode.CONSERVATION_VIOLATION, "Held stock underflow on commit");
        }
        b.held -= line.quantity();
        b.sold += line.quantity();
        b.assertConserved();
      }
      MutationRecord rec =
          slot.appendMutation(
              operationId,
              MutationType.COMMIT,
              hashPort,
              "COMMIT:" + operationId + ":" + reservationId,
              now,
              reservationId,
              "{\"reservationId\":\"" + reservationId + "\"}");
      ReservationSnapshot updated =
          new ReservationSnapshot(
              res.reservationId(),
              res.operationId(),
              res.idempotencyKey(),
              res.canonicalFingerprint(),
              res.campaignId(),
              res.performanceId(),
              res.customerId(),
              res.laneId(),
              res.epoch(),
              res.sequence(),
              ReservationStatus.COMMITTED,
              res.acceptedAt(),
              res.checkoutDeadline(),
              res.lines());
      slot.reservations.put(reservationId, updated);
      globalOperations.put(res.operationId(), updated);
      slot.appliedOps.put(operationId, "COMMITTED");
      return Optional.of(slot.freezeBatch(ownerInstanceId, List.of(rec), hashPort));
    }
  }

  @Override
  public Optional<MutationBatch> executeRelease(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      String releaseAuthorizationId,
      boolean stillSellable,
      Instant now) {
    if (releaseAuthorizationId == null || releaseAuthorizationId.isBlank()) {
      throw new InventoryDomainException(
          InventoryErrorCode.MISSING_RELEASE_PROOF, "Release requires releaseAuthorizationId");
    }
    LaneSlot slot = requireActiveSlot(laneKey, epoch);
    synchronized (slot) {
      if (slot.appliedOps.containsKey(operationId)) {
        return Optional.empty();
      }
      ReservationSnapshot res = slot.reservations.get(reservationId);
      if (res == null) {
        throw new InventoryDomainException(
            InventoryErrorCode.RESERVATION_NOT_FOUND, "Reservation not found: " + reservationId);
      }
      if (res.status() == ReservationStatus.RELEASED) {
        return Optional.empty();
      }
      if (res.status() == ReservationStatus.COMMITTED) {
        throw new InventoryDomainException(
            InventoryErrorCode.EXCLUSIVE_STATE_CONFLICT,
            "Cannot release already COMMITTED reservation " + reservationId);
      }
      int totalQty = 0;
      for (ReservationLine line : res.lines()) {
        MutableBucket b = slot.buckets.get(line.categoryId());
        if (b == null || b.held < line.quantity()) {
          throw new InventoryDomainException(
              InventoryErrorCode.CONSERVATION_VIOLATION, "Held stock underflow on release");
        }
        b.held -= line.quantity();
        OfferPolicy pol = slot.policies.get(line.offerId());
        boolean dedicatedActive = pol != null && pol.active();
        if (!stillSellable) {
          b.retired += line.quantity();
        } else if (line.sourceType() == InventorySourceType.DEDICATED && dedicatedActive) {
          b.dedicated.merge(line.offerId(), line.quantity(), Integer::sum);
        } else {
          b.general += line.quantity();
        }
        b.assertConserved();
        Integer remQ = slot.remainingQuota.get(line.offerId());
        if (remQ != null) {
          slot.remainingQuota.put(line.offerId(), remQ + line.quantity());
        }
        totalQty += line.quantity();
      }
      String allowKey = res.campaignId() + ":" + res.customerId();
      final int releasedQty = totalQty;
      slot.customerAllowanceUsed.compute(
          allowKey, (k, v) -> v == null ? 0 : Math.max(0, v - releasedQty));
      if (reservationId.equals(slot.activeGuards.get(res.customerId()))) {
        slot.activeGuards.remove(res.customerId());
      }
      MutationRecord rec =
          slot.appendMutation(
              operationId,
              MutationType.RELEASE,
              hashPort,
              "REL:" + operationId + ":" + reservationId + ":" + releaseAuthorizationId,
              now,
              reservationId,
              "{\"reservationId\":\""
                  + reservationId
                  + "\",\"auth\":\""
                  + releaseAuthorizationId
                  + "\"}");
      ReservationSnapshot updated =
          new ReservationSnapshot(
              res.reservationId(),
              res.operationId(),
              res.idempotencyKey(),
              res.canonicalFingerprint(),
              res.campaignId(),
              res.performanceId(),
              res.customerId(),
              res.laneId(),
              res.epoch(),
              res.sequence(),
              ReservationStatus.RELEASED,
              res.acceptedAt(),
              res.checkoutDeadline(),
              res.lines());
      slot.reservations.put(reservationId, updated);
      globalOperations.put(res.operationId(), updated);
      slot.appliedOps.put(operationId, "RELEASED");
      return Optional.of(slot.freezeBatch(ownerInstanceId, List.of(rec), hashPort));
    }
  }

  @Override
  public Optional<MutationBatch> executeFinalizeGuard(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID customerId,
      UUID reservationId,
      Instant now) {
    LaneSlot slot = requireActiveSlot(laneKey, epoch);
    synchronized (slot) {
      if (slot.appliedOps.containsKey(operationId)) {
        return Optional.empty();
      }
      if (reservationId.equals(slot.activeGuards.get(customerId))) {
        slot.activeGuards.remove(customerId);
      }
      MutationRecord rec =
          slot.appendMutation(
              operationId,
              MutationType.FINALIZE_GUARD,
              hashPort,
              "FIN:" + operationId + ":" + reservationId,
              now,
              reservationId,
              "{\"reservationId\":\"" + reservationId + "\"}");
      slot.appliedOps.put(operationId, "FINALIZED");
      return Optional.of(slot.freezeBatch(ownerInstanceId, List.of(rec), hashPort));
    }
  }

  @Override
  public Optional<MutationBatch> executeRestoreOrRetire(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      boolean eligibleForResale,
      Instant now) {
    LaneSlot slot = requireActiveSlot(laneKey, epoch);
    synchronized (slot) {
      if (slot.appliedOps.containsKey(operationId)) {
        return Optional.empty();
      }
      ReservationSnapshot res = slot.reservations.get(reservationId);
      if (res == null || res.status() != ReservationStatus.COMMITTED) {
        throw new InventoryDomainException(
            InventoryErrorCode.EXCLUSIVE_STATE_CONFLICT,
            "Restore/retire requires COMMITTED reservation " + reservationId);
      }
      int totalQty = 0;
      for (ReservationLine line : res.lines()) {
        MutableBucket b = slot.buckets.get(line.categoryId());
        if (b == null || b.sold < line.quantity()) {
          throw new InventoryDomainException(
              InventoryErrorCode.CONSERVATION_VIOLATION, "Sold stock underflow");
        }
        b.sold -= line.quantity();
        OfferPolicy pol = slot.policies.get(line.offerId());
        boolean dedicatedActive = pol != null && pol.active();
        if (!eligibleForResale) {
          b.retired += line.quantity();
        } else if (line.sourceType() == InventorySourceType.DEDICATED && dedicatedActive) {
          b.dedicated.merge(line.offerId(), line.quantity(), Integer::sum);
        } else {
          b.general += line.quantity();
        }
        b.assertConserved();
        if (eligibleForResale) {
          Integer remQ = slot.remainingQuota.get(line.offerId());
          if (remQ != null) {
            slot.remainingQuota.put(line.offerId(), remQ + line.quantity());
          }
        }
        totalQty += line.quantity();
      }
      // Non-resellable paid refund stays chargeable (do NOT decrement customerAllowanceUsed!)
      if (eligibleForResale) {
        String allowKey = res.campaignId() + ":" + res.customerId();
        final int restoredQty = totalQty;
        slot.customerAllowanceUsed.compute(
            allowKey, (k, v) -> v == null ? 0 : Math.max(0, v - restoredQty));
      }
      ReservationStatus nextStatus =
          eligibleForResale
              ? ReservationStatus.REFUNDED_RESTORED
              : ReservationStatus.REFUNDED_RETIRED;
      ReservationSnapshot updated =
          new ReservationSnapshot(
              res.reservationId(),
              res.operationId(),
              res.idempotencyKey(),
              res.canonicalFingerprint(),
              res.campaignId(),
              res.performanceId(),
              res.customerId(),
              res.laneId(),
              res.epoch(),
              res.sequence(),
              nextStatus,
              res.acceptedAt(),
              res.checkoutDeadline(),
              res.lines());
      slot.reservations.put(reservationId, updated);
      globalOperations.put(res.operationId(), updated);
      MutationRecord rec =
          slot.appendMutation(
              operationId,
              eligibleForResale ? MutationType.RESTORE : MutationType.RETIRE,
              hashPort,
              "REF:" + operationId + ":" + reservationId + ":" + eligibleForResale,
              now,
              reservationId,
              "{\"reservationId\":\""
                  + reservationId
                  + "\",\"resellable\":"
                  + eligibleForResale
                  + "}");
      slot.appliedOps.put(operationId, nextStatus.name());
      return Optional.of(slot.freezeBatch(ownerInstanceId, List.of(rec), hashPort));
    }
  }

  @Override
  public Optional<MutationBatch> executeTransferSourceDebit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      UUID categoryId,
      UUID offerId,
      InventorySourceType sourceType,
      int quantity,
      int quotaQuantity,
      Instant now) {
    LaneSlot slot = requireActiveSlot(laneKey, epoch);
    synchronized (slot) {
      String opKey = "XFER_DEBIT:" + transferId;
      if (slot.appliedOps.containsKey(opKey)) {
        return Optional.empty();
      }
      MutableBucket b = slot.buckets.get(categoryId);
      if (b == null) {
        throw new InventoryDomainException(InventoryErrorCode.INVALID_REQUEST, "Unknown category");
      }
      if (sourceType == InventorySourceType.GENERAL) {
        if (b.general < quantity) {
          throw new InventoryDomainException(
              InventoryErrorCode.INSUFFICIENT_STOCK, "Insufficient source general stock");
        }
        b.general -= quantity;
      } else {
        int d = b.dedicated.getOrDefault(offerId, 0);
        if (d < quantity) {
          throw new InventoryDomainException(
              InventoryErrorCode.INSUFFICIENT_STOCK, "Insufficient source dedicated stock");
        }
        b.dedicated.put(offerId, d - quantity);
      }
      b.inTransit += quantity;
      b.assertConserved();
      if (quotaQuantity > 0 && offerId != null) {
        Integer rem = slot.remainingQuota.get(offerId);
        if (rem != null) {
          if (rem < quotaQuantity) {
            throw new InventoryDomainException(
                InventoryErrorCode.OFFER_CAP_EXCEEDED, "Insufficient source offer quota");
          }
          slot.remainingQuota.put(offerId, rem - quotaQuantity);
        }
      }
      MutationRecord rec =
          slot.appendMutation(
              opKey,
              MutationType.TRANSFER_SOURCE_DEBIT,
              hashPort,
              "XD:" + transferId + ":" + quantity,
              now,
              null,
              "{\"transferId\":\"" + transferId + "\",\"qty\":" + quantity + "}");
      slot.appliedOps.put(opKey, "DEBITED");
      return Optional.of(slot.freezeBatch(ownerInstanceId, List.of(rec), hashPort));
    }
  }

  @Override
  public Optional<MutationBatch> executeTransferDestinationCredit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      String sourceDebitProof,
      UUID categoryId,
      UUID offerId,
      InventorySourceType sourceType,
      int quantity,
      int quotaQuantity,
      Instant now) {
    if (sourceDebitProof == null || sourceDebitProof.isBlank()) {
      throw new InventoryDomainException(
          InventoryErrorCode.MISSING_SOURCE_DEBIT_PROOF, "Source debit proof required");
    }
    LaneSlot slot = requireActiveSlot(laneKey, epoch);
    synchronized (slot) {
      String opKey = "XFER_CREDIT:" + transferId;
      if (slot.appliedOps.containsKey(opKey)) {
        return Optional.empty();
      }
      MutableBucket b = slot.buckets.computeIfAbsent(categoryId, id -> new MutableBucket(id, 0));
      b.effectiveCapacity += quantity;
      if (sourceType == InventorySourceType.GENERAL) {
        b.general += quantity;
      } else {
        b.dedicated.merge(offerId, quantity, Integer::sum);
      }
      b.assertConserved();
      if (quotaQuantity > 0 && offerId != null) {
        Integer rem = slot.remainingQuota.get(offerId);
        if (rem != null) {
          slot.remainingQuota.put(offerId, rem + quotaQuantity);
        }
      }
      MutationRecord rec =
          slot.appendMutation(
              opKey,
              MutationType.TRANSFER_DEST_CREDIT,
              hashPort,
              "XC:" + transferId + ":" + quantity + ":" + sourceDebitProof,
              now,
              null,
              "{\"transferId\":\"" + transferId + "\",\"qty\":" + quantity + "}");
      slot.appliedOps.put(opKey, "CREDITED");
      return Optional.of(slot.freezeBatch(ownerInstanceId, List.of(rec), hashPort));
    }
  }

  @Override
  public void completeTransferSourceInTransit(
      LaneKey sourceLaneKey, UUID transferId, UUID categoryId, int quantity) {
    LaneSlot slot = lanes.get(sourceLaneKey);
    if (slot == null) {
      return;
    }
    synchronized (slot) {
      String opKey = "XFER_COMPLETE:" + transferId;
      if (slot.appliedOps.containsKey(opKey)) {
        return;
      }
      MutableBucket b = slot.buckets.get(categoryId);
      if (b != null && b.inTransit >= quantity && b.effectiveCapacity >= quantity) {
        b.inTransit -= quantity;
        b.effectiveCapacity -= quantity;
        b.assertConserved();
        slot.appliedOps.put(opKey, "COMPLETED");
      }
    }
  }

  @Override
  public String executeManageGrantBinding(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      boolean revoke,
      String bindingKey,
      Instant now) {
    LaneSlot slot = requireActiveSlot(laneKey, epoch);
    synchronized (slot) {
      String existing = slot.appliedOps.get(operationId);
      if (existing != null) {
        return existing;
      }
      String outcome;
      if (!revoke) {
        slot.permitBindings.putIfAbsent(bindingKey, "ACTIVE");
        outcome = "INSTALLED";
      } else {
        String cur = slot.permitBindings.get(bindingKey);
        if (cur != null && cur.startsWith("CONSUMED:")) {
          outcome = "ALREADY_CONSUMED";
        } else {
          slot.permitBindings.put(bindingKey, "REVOKED");
          outcome = "UNUSED_REVOKED";
        }
      }
      slot.appliedOps.put(operationId, outcome);
      return outcome;
    }
  }

  @Override
  public void fenceLane(LaneKey laneKey, long expectedEpoch, Instant now) {
    LaneSlot slot = lanes.get(laneKey);
    if (slot == null) {
      return;
    }
    synchronized (slot) {
      if (slot.epoch == expectedEpoch) {
        slot.state = LaneLifecycleState.FENCING;
      }
    }
  }

  @Override
  public void markDurableAck(LaneKey laneKey, long epoch, long ackedThroughSeq) {
    LaneSlot slot = lanes.get(laneKey);
    if (slot == null) {
      return;
    }
    synchronized (slot) {
      if (slot.epoch != epoch) {
        return;
      }
      slot.unackedBatches.keySet().removeIf(seq -> seq <= ackedThroughSeq);
      for (Map.Entry<UUID, ReservationSnapshot> e : new ArrayList<>(slot.reservations.entrySet())) {
        ReservationSnapshot r = e.getValue();
        if (r.status() == ReservationStatus.PROVISIONAL && r.sequence() <= ackedThroughSeq) {
          ReservationSnapshot held =
              new ReservationSnapshot(
                  r.reservationId(),
                  r.operationId(),
                  r.idempotencyKey(),
                  r.canonicalFingerprint(),
                  r.campaignId(),
                  r.performanceId(),
                  r.customerId(),
                  r.laneId(),
                  r.epoch(),
                  r.sequence(),
                  ReservationStatus.HELD,
                  r.acceptedAt(),
                  r.checkoutDeadline(),
                  r.lines());
          slot.reservations.put(r.reservationId(), held);
          globalOperations.put(r.operationId(), held);
        }
      }
    }
  }

  @Override
  public Optional<LaneStateSnapshot> snapshotLane(LaneKey laneKey) {
    LaneSlot slot = lanes.get(laneKey);
    if (slot == null) {
      return Optional.empty();
    }
    synchronized (slot) {
      Map<UUID, CategoryBucket> buckets = new LinkedHashMap<>();
      for (MutableBucket b : slot.buckets.values()) {
        buckets.put(b.categoryId, b.toImmutable());
      }
      return Optional.of(
          new LaneStateSnapshot(
              slot.laneKey,
              slot.epoch,
              slot.sequence,
              slot.endHash,
              slot.state,
              buckets,
              slot.policies,
              slot.remainingQuota,
              slot.customerAllowanceUsed,
              slot.activeGuards,
              slot.permitBindings,
              slot.reservations,
              Instant.now()));
    }
  }

  @Override
  public Optional<ReservationSnapshot> findReservation(LaneKey laneKey, UUID reservationId) {
    LaneSlot slot = lanes.get(laneKey);
    if (slot == null) {
      return Optional.empty();
    }
    synchronized (slot) {
      return Optional.ofNullable(slot.reservations.get(reservationId));
    }
  }

  @Override
  public Optional<ReservationSnapshot> findOperation(String operationId) {
    return Optional.ofNullable(globalOperations.get(operationId));
  }

  @Override
  public int configuredLaneCount(UUID performanceId) {
    return performanceLaneCounts.getOrDefault(performanceId, 0);
  }

  @Override
  public void rebuildAndActivateLane(
      LaneStateSnapshot certifiedSnapshot, long newEpoch, Instant now) {
    LaneSlot rebuilt = new LaneSlot(certifiedSnapshot.laneKey(), newEpoch);
    rebuilt.sequence = 0L;
    rebuilt.endHash = "GENESIS";
    rebuilt.state = LaneLifecycleState.ACTIVE;
    for (CategoryBucket b : certifiedSnapshot.categoryBuckets().values()) {
      MutableBucket mb = new MutableBucket(b.categoryId(), b.effectiveCapacity());
      mb.general = b.generalAvailable();
      mb.dedicated.putAll(b.dedicatedAvailableByOffer());
      mb.held = b.held();
      mb.sold = b.sold();
      mb.retired = b.retired();
      mb.inTransit = b.inTransit();
      mb.assertConserved();
      rebuilt.buckets.put(b.categoryId(), mb);
    }
    rebuilt.policies.putAll(certifiedSnapshot.offerPolicies());
    rebuilt.remainingQuota.putAll(certifiedSnapshot.remainingQuotaByOffer());
    rebuilt.customerAllowanceUsed.putAll(certifiedSnapshot.customerAllowanceUsed());
    rebuilt.activeGuards.putAll(certifiedSnapshot.activeGuardsByCustomer());
    rebuilt.permitBindings.putAll(certifiedSnapshot.permitBindings());
    for (ReservationSnapshot res : certifiedSnapshot.reservations().values()) {
      rebuilt.reservations.put(res.reservationId(), res);
      rebuilt.idemToReservation.put(res.idempotencyKey(), res.reservationId());
      globalOperations.put(res.operationId(), res);
    }
    lanes.put(certifiedSnapshot.laneKey(), rebuilt);
  }

  /** Simulates total Redis shard crash/wipe for ADR-01 recovery proof tests. */
  public void simulateRedisWipe(LaneKey laneKey) {
    lanes.remove(laneKey);
  }

  private LaneSlot requireActiveSlot(LaneKey laneKey, long expectedEpoch) {
    LaneSlot slot = lanes.get(laneKey);
    if (slot == null) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, "Lane not initialized: " + laneKey);
    }
    synchronized (slot) {
      if (slot.state != LaneLifecycleState.ACTIVE || slot.epoch != expectedEpoch) {
        throw new InventoryDomainException(
            InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
            "Lane fenced or epoch mismatch: expected " + expectedEpoch + " got " + slot.epoch);
      }
      return slot;
    }
  }

  private record ValidatedLine(OfferPolicy policy, MutableBucket bucket, int qty) {}

  private static final class MutableBucket {
    private final UUID categoryId;
    private int effectiveCapacity;
    private int general;
    private final Map<UUID, Integer> dedicated = new LinkedHashMap<>();
    private int held;
    private int sold;
    private int retired;
    private int inTransit;

    private MutableBucket(UUID categoryId, int initialGeneral) {
      this.categoryId = categoryId;
      this.effectiveCapacity = initialGeneral;
      this.general = initialGeneral;
    }

    private void assertConserved() {
      CategoryBucket.assertConserved(
          categoryId, effectiveCapacity, general, dedicated, held, sold, retired, inTransit);
    }

    private CategoryBucket toImmutable() {
      return new CategoryBucket(
          categoryId, effectiveCapacity, general, dedicated, held, sold, retired, inTransit);
    }
  }

  private static final class LaneSlot {
    private final LaneKey laneKey;
    private final long epoch;
    private long sequence;
    private String endHash = "GENESIS";
    private LaneLifecycleState state = LaneLifecycleState.ACTIVE;
    private final Map<UUID, MutableBucket> buckets = new LinkedHashMap<>();
    private final Map<UUID, OfferPolicy> policies = new LinkedHashMap<>();
    private final Map<UUID, Integer> remainingQuota = new LinkedHashMap<>();
    private final Map<String, Integer> customerAllowanceUsed = new LinkedHashMap<>();
    private final Map<UUID, UUID> activeGuards = new LinkedHashMap<>();
    private final Map<String, String> permitBindings = new LinkedHashMap<>();
    private final Map<UUID, ReservationSnapshot> reservations = new LinkedHashMap<>();
    private final Map<String, UUID> idemToReservation = new LinkedHashMap<>();
    private final Map<String, String> appliedOps = new LinkedHashMap<>();
    private final Map<Long, MutationBatch> unackedBatches = new LinkedHashMap<>();

    private LaneSlot(LaneKey laneKey, long epoch) {
      this.laneKey = laneKey;
      this.epoch = epoch;
    }

    private MutationRecord appendMutation(
        String opId,
        MutationType type,
        HashPort hashPort,
        String payloadSeed,
        Instant now,
        UUID reservationId,
        String detailJson) {
      sequence++;
      String prior = endHash;
      String pHash = hashPort.sha256Hex(payloadSeed);
      String nextHash = hashPort.sha256Hex(prior + "|" + epoch + "|" + sequence + "|" + pHash);
      endHash = nextHash;
      return new MutationRecord(
          epoch, sequence, opId, type, pHash, prior, nextHash, now, reservationId, detailJson);
    }

    private MutationBatch freezeBatch(
        String ownerInstanceId, List<MutationRecord> records, HashPort hashPort) {
      MutationRecord first = records.getFirst();
      MutationRecord last = records.getLast();
      String pHash =
          hashPort.sha256Hex(
              laneKey.fifoGroupId()
                  + "|"
                  + epoch
                  + "|"
                  + first.sequence()
                  + "-"
                  + last.sequence()
                  + "|"
                  + last.endHash());
      return new MutationBatch(
          laneKey,
          epoch,
          ownerInstanceId,
          UUID.randomUUID(),
          first.sequence(),
          last.sequence(),
          first.priorHash(),
          last.endHash(),
          pHash,
          records);
    }
  }
}
