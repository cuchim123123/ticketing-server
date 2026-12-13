package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.LuaReserveExecution;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxPublishRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Slim {@code @Profile("test")} facade implementing {@link InventoryLaneEnginePort} with 1:1 Redis
 * Cluster Lua transactional-outbox semantics across focused per-lane simulators.
 */
public final class InMemoryLuaLaneEngine implements InventoryLaneEnginePort {
  private final Map<LaneKey, InMemoryLaneSlot> lanes = new ConcurrentHashMap<>();
  private final Map<UUID, Integer> performanceLaneCounts = new ConcurrentHashMap<>();
  private final Map<String, ReservationSnapshot> globalOperations = new ConcurrentHashMap<>();
  private final InMemoryAdminAndTransferSimulator adminSimulator;
  private final InMemoryReservationSimulator reservationSimulator;

  public InMemoryLuaLaneEngine(HashPort hashPort, ObjectMapper objectMapper) {
    HashPort hash = Objects.requireNonNull(hashPort, "hashPort required");
    RedisLaneCodec codec =
        new RedisLaneCodec(Objects.requireNonNull(objectMapper, "objectMapper required"));
    this.adminSimulator = new InMemoryAdminAndTransferSimulator(hash, codec);
    this.reservationSimulator = new InMemoryReservationSimulator(hash, codec, globalOperations);
  }

  public void simulateRedisDataLoss(LaneKey laneKey) {
    lanes.remove(laneKey);
  }

  public void simulateRedisWipe(LaneKey laneKey) {
    lanes.remove(laneKey);
  }

  public void corruptGeneralAvailableForTest(LaneKey laneKey, UUID categoryId, int corruptedValue) {
    InMemoryLaneSlot slot = lanes.get(laneKey);
    if (slot == null) {
      return;
    }
    slot.lock.lock();
    try {
      InMemoryLaneSlot.MutableBucket b = slot.buckets.get(categoryId);
      if (b != null) {
        b.generalAvailable = corruptedValue;
      }
    } finally {
      slot.lock.unlock();
    }
  }

  @Override
  public LaneMutationReceipt initializeCapacity(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      Map<UUID, Integer> initialGeneralByCategory,
      Instant now) {
    InMemoryLaneSlot slot =
        lanes.computeIfAbsent(laneKey, k -> new InMemoryLaneSlot(laneKey, epoch, ownerInstanceId));
    LaneMutationReceipt receipt =
        adminSimulator.initializeCapacity(
            slot, epoch, ownerInstanceId, operationId, initialGeneralByCategory, now);
    performanceLaneCounts.merge(laneKey.performanceId(), laneKey.laneId() + 1, Math::max);
    return receipt;
  }

  @Override
  public LaneMutationReceipt prepareDedicatedAllocation(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID categoryId,
      UUID offerId,
      int dedicatedDelta,
      Integer quantityCap,
      Instant now) {
    return adminSimulator.prepareDedicatedAllocation(
        requireSlot(laneKey),
        epoch,
        ownerInstanceId,
        operationId,
        categoryId,
        offerId,
        dedicatedDelta,
        quantityCap,
        now);
  }

  @Override
  public LaneMutationReceipt activateOfferPolicy(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      OfferPolicy policy,
      Instant now) {
    return adminSimulator.activateOfferPolicy(
        requireSlot(laneKey), epoch, ownerInstanceId, operationId, policy, now);
  }

  @Override
  public LaneMutationReceipt closeCampaign(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID campaignId,
      Instant now) {
    return adminSimulator.closeCampaign(
        requireSlot(laneKey), epoch, ownerInstanceId, operationId, campaignId, now);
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
    return executeReserveAndFreeze(
        laneKey,
        lease,
        customerId,
        campaignId,
        idempotencyKey,
        canonicalFingerprint,
        operationId,
        candidateReservationId,
        items,
        authLeaseExpiresAt,
        permitBindingKey,
        permitExpiresAt,
        Set.of(),
        now);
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
      Set<String> verifiedCallerGroups,
      Instant now) {
    return reservationSimulator.executeReserveAndFreeze(
        requireSlot(laneKey),
        lease,
        customerId,
        campaignId,
        idempotencyKey,
        canonicalFingerprint,
        operationId,
        candidateReservationId,
        items,
        authLeaseExpiresAt,
        permitBindingKey,
        permitExpiresAt,
        verifiedCallerGroups,
        now);
  }

  @Override
  public LaneMutationReceipt executeCommit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      Instant now) {
    return reservationSimulator.executeCommit(
        requireSlot(laneKey), epoch, ownerInstanceId, operationId, reservationId, now);
  }

  @Override
  public LaneMutationReceipt executeRelease(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      String releaseAuthorizationId,
      boolean stillSellable,
      Instant now) {
    return reservationSimulator.executeRelease(
        requireSlot(laneKey),
        epoch,
        ownerInstanceId,
        operationId,
        reservationId,
        releaseAuthorizationId,
        stillSellable,
        now);
  }

  @Override
  public LaneMutationReceipt executeFinalizeGuard(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID customerId,
      UUID reservationId,
      Instant now) {
    return reservationSimulator.executeFinalizeGuard(
        requireSlot(laneKey), epoch, ownerInstanceId, operationId, customerId, reservationId, now);
  }

  @Override
  public LaneMutationReceipt executeRestoreOrRetire(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      boolean eligibleForResale,
      Instant now) {
    return reservationSimulator.executeRestoreOrRetire(
        requireSlot(laneKey),
        epoch,
        ownerInstanceId,
        operationId,
        reservationId,
        eligibleForResale,
        now);
  }

  @Override
  public LaneMutationReceipt executeTransferSourceDebit(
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
    return adminSimulator.executeTransferSourceDebit(
        requireSlot(laneKey),
        epoch,
        ownerInstanceId,
        transferId,
        categoryId,
        offerId,
        sourceType,
        quantity,
        quotaQuantity,
        now);
  }

  @Override
  public LaneMutationReceipt executeTransferDestinationCredit(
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
    return adminSimulator.executeTransferDestinationCredit(
        requireSlot(laneKey),
        epoch,
        ownerInstanceId,
        transferId,
        sourceDebitProof,
        categoryId,
        offerId,
        sourceType,
        quantity,
        quotaQuantity,
        now);
  }

  @Override
  public LaneMutationReceipt executeCompleteTransferInTransit(
      LaneKey sourceLaneKey,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      UUID categoryId,
      int quantity,
      Instant now) {
    return adminSimulator.executeCompleteTransferInTransit(
        requireSlot(sourceLaneKey), epoch, ownerInstanceId, transferId, categoryId, quantity, now);
  }

  @Override
  public LaneMutationReceipt executeManageGrantBinding(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      boolean revoke,
      String bindingKey,
      Instant now) {
    return executeManageGrantBinding(
        laneKey, epoch, ownerInstanceId, operationId, revoke, bindingKey, null, null, null, now);
  }

  @Override
  public LaneMutationReceipt executeManageGrantBinding(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      boolean revoke,
      String bindingKey,
      UUID customerId,
      UUID campaignId,
      Instant expiresAt,
      Instant now) {
    return adminSimulator.executeManageGrantBinding(
        requireSlot(laneKey),
        epoch,
        ownerInstanceId,
        operationId,
        revoke,
        bindingKey,
        customerId,
        campaignId,
        expiresAt,
        now);
  }

  @Override
  public void fenceLane(LaneKey laneKey, long expectedEpoch, Instant now) {
    InMemoryLaneSlot slot = lanes.get(laneKey);
    if (slot != null) {
      InMemoryOutboxOperator.fenceLane(slot, expectedEpoch);
    }
  }

  @Override
  public void cancelLane(LaneKey laneKey, long expectedEpoch, Instant now) {
    InMemoryLaneSlot slot = lanes.get(laneKey);
    if (slot != null) {
      InMemoryOutboxOperator.cancelLane(slot, expectedEpoch);
    }
  }

  @Override
  public long readAckedSequence(LaneKey laneKey, long expectedEpoch) {
    InMemoryLaneSlot slot = lanes.get(laneKey);
    return slot == null ? 0L : InMemoryOutboxOperator.readAckedSequence(slot, expectedEpoch);
  }

  @Override
  public long pendingOutboxCount(LaneKey laneKey) {
    InMemoryLaneSlot slot = lanes.get(laneKey);
    return slot == null ? 0L : InMemoryOutboxOperator.pendingCount(slot);
  }

  @Override
  public List<OutboxPublishRecord> readPendingOutboxRange(
      LaneKey laneKey, long expectedEpoch, long fromSeq, int maxCount) {
    InMemoryLaneSlot slot = lanes.get(laneKey);
    return slot == null
        ? List.of()
        : InMemoryOutboxOperator.readPendingRange(slot, expectedEpoch, fromSeq, maxCount);
  }

  @Override
  public boolean acknowledgeOutboxPrefix(
      LaneKey laneKey,
      long expectedEpoch,
      String expectedOwnerInstanceId,
      long fromSeq,
      long toSeq,
      Instant now) {
    InMemoryLaneSlot slot = lanes.get(laneKey);
    return slot != null
        && InMemoryOutboxOperator.acknowledgePrefix(
            slot, expectedEpoch, expectedOwnerInstanceId, fromSeq, toSeq, globalOperations);
  }

  @Override
  public Optional<LaneStateSnapshot> snapshotLane(LaneKey laneKey) {
    InMemoryLaneSlot slot = lanes.get(laneKey);
    if (slot == null) {
      return Optional.empty();
    }
    slot.lock.lock();
    try {
      return Optional.of(slot.toSnapshot());
    } finally {
      slot.lock.unlock();
    }
  }

  @Override
  public Optional<ReservationSnapshot> findReservation(LaneKey laneKey, UUID reservationId) {
    InMemoryLaneSlot slot = lanes.get(laneKey);
    if (slot == null) {
      return Optional.empty();
    }
    slot.lock.lock();
    try {
      return Optional.ofNullable(slot.reservations.get(reservationId));
    } finally {
      slot.lock.unlock();
    }
  }

  @Override
  public Optional<ReservationSnapshot> findOperation(String operationId) {
    return Optional.ofNullable(globalOperations.get(operationId));
  }

  @Override
  public int configuredLaneCount(UUID performanceId) {
    return performanceLaneCounts.getOrDefault(performanceId, 1);
  }

  @Override
  public void rebuildShadowLane(
      LaneStateSnapshot certifiedSnapshot, long newEpoch, String newOwnerInstanceId, Instant now) {
    InMemoryLaneSlot rebuilt =
        InMemoryLaneSlot.rebuildShadowFrom(
            certifiedSnapshot, newEpoch, newOwnerInstanceId, globalOperations);
    lanes.put(certifiedSnapshot.laneKey(), rebuilt);
    performanceLaneCounts.merge(
        certifiedSnapshot.laneKey().performanceId(),
        certifiedSnapshot.laneKey().laneId() + 1,
        Math::max);
  }

  @Override
  public boolean verifyRebuiltLane(LaneStateSnapshot expectedSnapshot, long expectedEpoch) {
    InMemoryLaneSlot slot = lanes.get(expectedSnapshot.laneKey());
    if (slot == null) {
      return false;
    }
    slot.lock.lock();
    try {
      return slot.matchesRebuiltExpectation(expectedSnapshot, expectedEpoch);
    } finally {
      slot.lock.unlock();
    }
  }

  @Override
  public void activateRebuiltLane(
      LaneKey laneKey, long expectedEpoch, String newOwnerInstanceId, Instant now) {
    InMemoryLaneSlot slot = requireSlot(laneKey);
    slot.lock.lock();
    try {
      if (slot.epoch != expectedEpoch
          || slot.state != LaneLifecycleState.VERIFYING
          || !slot.ownerInstanceId.equals(newOwnerInstanceId)) {
        throw new InventoryDomainException(
            InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
            "Cannot activate lane unless in VERIFYING state for expected epoch/owner");
      }
      slot.state = LaneLifecycleState.ACTIVE;
    } finally {
      slot.lock.unlock();
    }
  }

  private InMemoryLaneSlot requireSlot(LaneKey laneKey) {
    InMemoryLaneSlot slot = lanes.get(laneKey);
    if (slot == null) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Lane not initialized in Redis " + laneKey);
    }
    return slot;
  }
}
