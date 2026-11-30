package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.LuaReserveExecution;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

public interface InventoryLaneEnginePort {
  Optional<MutationBatch> initializeCapacity(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      Map<UUID, Integer> initialGeneralByCategory,
      Instant now);

  Optional<MutationBatch> prepareDedicatedAllocation(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID categoryId,
      UUID offerId,
      int dedicatedDelta,
      Integer quantityCap,
      Instant now);

  Optional<MutationBatch> activateOfferPolicy(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      OfferPolicy policy,
      Instant now);

  Optional<MutationBatch> closeCampaign(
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

  Optional<MutationBatch> executeCommit(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      Instant now);

  Optional<MutationBatch> executeRelease(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      String releaseAuthorizationId,
      boolean stillSellable,
      Instant now);

  Optional<MutationBatch> executeFinalizeGuard(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID customerId,
      UUID reservationId,
      Instant now);

  Optional<MutationBatch> executeRestoreOrRetire(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      UUID reservationId,
      boolean eligibleForResale,
      Instant now);

  Optional<MutationBatch> executeTransferSourceDebit(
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

  Optional<MutationBatch> executeTransferDestinationCredit(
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

  void completeTransferSourceInTransit(
      LaneKey sourceLaneKey, UUID transferId, UUID categoryId, int quantity);

  String executeManageGrantBinding(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      String operationId,
      boolean revoke,
      String bindingKey,
      Instant now);

  void fenceLane(LaneKey laneKey, long expectedEpoch, Instant now);

  void markDurableAck(LaneKey laneKey, long epoch, long ackedThroughSeq);

  Optional<LaneStateSnapshot> snapshotLane(LaneKey laneKey);

  default Optional<LaneStateSnapshot> snapshotLaneCompact(LaneKey laneKey) {
    return snapshotLane(laneKey);
  }

  default <T> T executeSerialized(LaneKey laneKey, Supplier<T> action) {
    return action.get();
  }

  Optional<ReservationSnapshot> findReservation(LaneKey laneKey, UUID reservationId);

  Optional<ReservationSnapshot> findOperation(String operationId);

  int configuredLaneCount(UUID performanceId);

  void rebuildAndActivateLane(LaneStateSnapshot certifiedSnapshot, long newEpoch, Instant now);
}
