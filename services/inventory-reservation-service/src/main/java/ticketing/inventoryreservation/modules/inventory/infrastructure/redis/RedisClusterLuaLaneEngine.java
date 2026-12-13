package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.LuaReserveExecution;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxPublishRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Slim {@link InventoryLaneEnginePort} facade over focused Redis Cluster Lua adapters
 * (administration, reservation lifecycle, transfers/outbox, and shadow recovery/rebuilding).
 */
public final class RedisClusterLuaLaneEngine implements InventoryLaneEnginePort, AutoCloseable {
  private final RedisClusterConnectionManager connectionManager;
  private final RedisLaneLocalCache localCache;
  private final RedisClusterAdminLuaAdapter adminAdapter;
  private final RedisClusterReservationLuaAdapter reservationAdapter;
  private final RedisClusterTransferAndOutboxAdapter transferAndOutboxAdapter;
  private final RedisLaneRebuilder rebuilder;

  public RedisClusterLuaLaneEngine(
      RedisClusterConnectionManager connectionManager,
      RedisLuaScriptExecutor scriptExecutor,
      RedisLaneCodec codec,
      RedisLaneRebuilder rebuilder,
      HashPort hashPort) {
    this.connectionManager =
        Objects.requireNonNull(connectionManager, "connectionManager required");
    Objects.requireNonNull(scriptExecutor, "scriptExecutor required");
    Objects.requireNonNull(codec, "codec required");
    this.rebuilder = Objects.requireNonNull(rebuilder, "rebuilder required");
    Objects.requireNonNull(hashPort, "hashPort required");
    this.localCache = new RedisLaneLocalCache(connectionManager, codec);
    this.adminAdapter =
        new RedisClusterAdminLuaAdapter(
            connectionManager, scriptExecutor, codec, localCache, hashPort);
    this.reservationAdapter =
        new RedisClusterReservationLuaAdapter(
            connectionManager, scriptExecutor, codec, localCache, hashPort);
    this.transferAndOutboxAdapter =
        new RedisClusterTransferAndOutboxAdapter(
            connectionManager, scriptExecutor, codec, localCache, hashPort);
  }

  @Override
  public LaneMutationReceipt initializeCapacity(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      Map<UUID, Integer> initialGeneralByCategory,
      Instant now) {
    return adminAdapter.initializeCapacity(
        laneKey, epoch, ownerInstanceId, operationId, initialGeneralByCategory, now);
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
    return adminAdapter.prepareDedicatedAllocation(
        laneKey,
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
    return adminAdapter.activateOfferPolicy(
        laneKey, epoch, ownerInstanceId, operationId, policy, now);
  }

  @Override
  public LaneMutationReceipt closeCampaign(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID campaignId,
      Instant now) {
    return adminAdapter.closeCampaign(
        laneKey, epoch, ownerInstanceId, operationId, campaignId, now);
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
    return reservationAdapter.executeReserveAndFreeze(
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
    return reservationAdapter.executeCommit(
        laneKey, epoch, ownerInstanceId, operationId, reservationId, now);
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
    return reservationAdapter.executeRelease(
        laneKey,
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
    return reservationAdapter.executeFinalizeGuard(
        laneKey, epoch, ownerInstanceId, operationId, customerId, reservationId, now);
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
    return reservationAdapter.executeRestoreOrRetire(
        laneKey, epoch, ownerInstanceId, operationId, reservationId, eligibleForResale, now);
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
    return transferAndOutboxAdapter.executeTransferSourceDebit(
        laneKey,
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
    return transferAndOutboxAdapter.executeTransferDestinationCredit(
        laneKey,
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
    return transferAndOutboxAdapter.executeCompleteTransferInTransit(
        sourceLaneKey, epoch, ownerInstanceId, transferId, categoryId, quantity, now);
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
    return adminAdapter.executeManageGrantBinding(
        laneKey, epoch, ownerInstanceId, operationId, revoke, bindingKey, now);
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
    return adminAdapter.executeManageGrantBinding(
        laneKey,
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
    transferAndOutboxAdapter.fenceLane(laneKey, expectedEpoch, now);
  }

  @Override
  public void cancelLane(LaneKey laneKey, long expectedEpoch, Instant now) {
    transferAndOutboxAdapter.cancelLane(laneKey, expectedEpoch, now);
  }

  @Override
  public long readAckedSequence(LaneKey laneKey, long expectedEpoch) {
    return transferAndOutboxAdapter.readAckedSequence(laneKey, expectedEpoch);
  }

  @Override
  public long pendingOutboxCount(LaneKey laneKey) {
    return transferAndOutboxAdapter.pendingOutboxCount(laneKey);
  }

  @Override
  public List<OutboxPublishRecord> readPendingOutboxRange(
      LaneKey laneKey, long expectedEpoch, long fromSeq, int maxCount) {
    return transferAndOutboxAdapter.readPendingOutboxRange(
        laneKey, expectedEpoch, fromSeq, maxCount);
  }

  @Override
  public boolean acknowledgeOutboxPrefix(
      LaneKey laneKey,
      long expectedEpoch,
      String expectedOwnerInstanceId,
      long fromSeq,
      long toSeq,
      Instant now) {
    return transferAndOutboxAdapter.acknowledgeOutboxPrefix(
        laneKey, expectedEpoch, expectedOwnerInstanceId, fromSeq, toSeq, now);
  }

  @Override
  public Optional<LaneStateSnapshot> snapshotLane(LaneKey laneKey) {
    return rebuilder.readLaneSnapshot(laneKey, true);
  }

  @Override
  public Optional<LaneStateSnapshot> snapshotLaneCompact(LaneKey laneKey) {
    return rebuilder.readLaneSnapshot(laneKey, false);
  }

  @Override
  public Optional<ReservationSnapshot> findReservation(LaneKey laneKey, UUID reservationId) {
    return reservationAdapter.findReservation(laneKey, reservationId);
  }

  @Override
  public Optional<ReservationSnapshot> findOperation(String operationId) {
    return localCache.findRecentOperation(operationId, reservationAdapter::findReservation);
  }

  @Override
  public int configuredLaneCount(UUID performanceId) {
    return localCache.configuredLaneCount(performanceId);
  }

  @Override
  public void rebuildShadowLane(
      LaneStateSnapshot certifiedSnapshot, long newEpoch, String newOwnerInstanceId, Instant now) {
    localCache.invalidateLane(certifiedSnapshot.laneKey());
    rebuilder.rebuildShadowLane(certifiedSnapshot, newEpoch, newOwnerInstanceId, now);
    localCache.mergeLocalLaneCount(
        certifiedSnapshot.laneKey().performanceId(), certifiedSnapshot.laneKey().laneId() + 1);
  }

  @Override
  public boolean verifyRebuiltLane(LaneStateSnapshot expectedSnapshot, long expectedEpoch) {
    return rebuilder.verifyRebuiltLane(expectedSnapshot, expectedEpoch);
  }

  @Override
  public void activateRebuiltLane(
      LaneKey laneKey, long expectedEpoch, String newOwnerInstanceId, Instant now) {
    rebuilder.activateRebuiltLane(laneKey, expectedEpoch, newOwnerInstanceId, now);
    localCache.invalidateLane(laneKey);
  }

  public long totalNonLuaRedisCalls() {
    return transferAndOutboxAdapter.totalNonLuaRedisCalls();
  }

  @PreDestroy
  @Override
  public void close() {
    connectionManager.close();
  }
}
