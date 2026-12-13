package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneMutationReceipt;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.LuaReserveExecution;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxPublishRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

public interface InventoryLaneEnginePort {
  LaneMutationReceipt initializeCapacity(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      Map<UUID, Integer> initialGeneralByCategory,
      Instant now);

  LaneMutationReceipt prepareDedicatedAllocation(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID categoryId,
      UUID offerId,
      int dedicatedDelta,
      Integer quantityCap,
      Instant now);

  LaneMutationReceipt activateOfferPolicy(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      OfferPolicy policy,
      Instant now);

  LaneMutationReceipt closeCampaign(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID campaignId,
      Instant now);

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
      Instant now);

  default LuaReserveExecution executeReserveAndFreeze(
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
        now);
  }

  LaneMutationReceipt executeCommit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      Instant now);

  LaneMutationReceipt executeRelease(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      String releaseAuthorizationId,
      boolean stillSellable,
      Instant now);

  LaneMutationReceipt executeFinalizeGuard(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID customerId,
      UUID reservationId,
      Instant now);

  LaneMutationReceipt executeRestoreOrRetire(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      boolean eligibleForResale,
      Instant now);

  LaneMutationReceipt executeTransferSourceDebit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      UUID categoryId,
      UUID offerId,
      InventorySourceType sourceType,
      int quantity,
      int quotaQuantity,
      Instant now);

  LaneMutationReceipt executeTransferDestinationCredit(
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
      Instant now);

  LaneMutationReceipt executeCompleteTransferInTransit(
      LaneKey sourceLaneKey,
      long epoch,
      String ownerInstanceId,
      UUID transferId,
      UUID categoryId,
      int quantity,
      Instant now);

  LaneMutationReceipt executeManageGrantBinding(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      boolean revoke,
      String bindingKey,
      Instant now);

  default LaneMutationReceipt executeManageGrantBinding(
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
    return executeManageGrantBinding(
        laneKey, epoch, ownerInstanceId, operationId, revoke, bindingKey, now);
  }

  void fenceLane(LaneKey laneKey, long expectedEpoch, Instant now);

  default void cancelLane(LaneKey laneKey, long expectedEpoch, Instant now) {
    fenceLane(laneKey, expectedEpoch, now);
  }

  long readAckedSequence(LaneKey laneKey, long expectedEpoch);

  long pendingOutboxCount(LaneKey laneKey);

  List<OutboxPublishRecord> readPendingOutboxRange(
      LaneKey laneKey, long expectedEpoch, long fromSeq, int maxCount);

  boolean acknowledgeOutboxPrefix(
      LaneKey laneKey,
      long expectedEpoch,
      String expectedOwnerInstanceId,
      long fromSeq,
      long toSeq,
      Instant now);

  Optional<LaneStateSnapshot> snapshotLane(LaneKey laneKey);

  default Optional<LaneStateSnapshot> snapshotLaneCompact(LaneKey laneKey) {
    return snapshotLane(laneKey);
  }

  Optional<ReservationSnapshot> findReservation(LaneKey laneKey, UUID reservationId);

  Optional<ReservationSnapshot> findOperation(String operationId);

  int configuredLaneCount(UUID performanceId);

  void rebuildShadowLane(
      LaneStateSnapshot certifiedSnapshot, long newEpoch, String newOwnerInstanceId, Instant now);

  boolean verifyRebuiltLane(LaneStateSnapshot expectedSnapshot, long expectedEpoch);

  void activateRebuiltLane(
      LaneKey laneKey, long expectedEpoch, String newOwnerInstanceId, Instant now);
}
