package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalApplyOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.PerformanceCutoffRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.EscrowTransfer;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * Inventory-owned DynamoDB control plane, transactional ordered journal, reservation state, poison
 * staging, and integration outbox.
 */
public interface InventoryJournalStorePort {
  LaneLease acquireInitialLease(
      LaneKey laneKey, String ownerInstanceId, Instant now, int leaseSeconds);

  default LaneLease acquireInitialLease(
      LaneKey laneKey,
      String ownerInstanceId,
      String ownerEndpoint,
      Instant now,
      int leaseSeconds) {
    return acquireInitialLease(laneKey, ownerInstanceId, now, leaseSeconds);
  }

  Optional<LaneLease> findLeaseFresh(LaneKey laneKey);

  default List<LaneLease> listAllLeases() {
    return List.of();
  }

  Optional<LaneLease> renewOwnedLease(LaneLease currentLease, Instant now, int leaseSeconds);

  boolean transitionLaneState(
      LaneKey laneKey,
      long expectedEpoch,
      long expectedVersion,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      Instant now);

  /**
   * Exclusively claims ({@code FENCING -> SEALING}) or advances ({@code SEALING -> REBUILDING ->
   * VERIFYING}) a lane recovery lifecycle state for {@code recoveryOwnerInstanceId} so two replicas
   * can never run concurrent shadow rebuilds on the same lane.
   */
  default boolean claimOrAdvanceRecoveryState(
      LaneKey laneKey,
      long expectedEpoch,
      long expectedVersion,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      String recoveryOwnerInstanceId,
      String recoveryOwnerEndpoint,
      Instant now,
      int recoveryLeaseSeconds) {
    return transitionLaneState(
        laneKey, expectedEpoch, expectedVersion, expectedCurrentState, nextState, now);
  }

  LaneLease activateNewEpochLease(
      LaneKey laneKey,
      long oldEpoch,
      long expectedVersion,
      String newOwnerInstanceId,
      Instant now,
      int leaseSeconds);

  default LaneLease activateNewEpochLease(
      LaneKey laneKey,
      long oldEpoch,
      long expectedVersion,
      String newOwnerInstanceId,
      String newOwnerEndpoint,
      Instant now,
      int leaseSeconds) {
    return activateNewEpochLease(
        laneKey, oldEpoch, expectedVersion, newOwnerInstanceId, now, leaseSeconds);
  }

  void saveCertifiedSnapshot(LaneStateSnapshot snapshot);

  Optional<LaneStateSnapshot> findLatestCertifiedSnapshot(LaneKey laneKey);

  JournalCheckpoint getOrInitCheckpoint(LaneKey laneKey, long epoch, Instant now);

  /**
   * Atomically verifies contiguous sequence, hash chain, and payload-aware deduplication, then
   * commits journal, conditional checkpoint, reservation/operation projections, and deterministic
   * integration outbox records in a single DynamoDB transaction (zero live Redis sampling).
   */
  JournalApplyOutcome applyOrderedBatch(MutationBatch batch, Instant now);

  /**
   * Atomically closes old epoch checkpoint so any unseen old-epoch batch is deterministically
   * rejected.
   */
  JournalCheckpoint applySeal(SealMarker seal, Instant now);

  /**
   * ADR-01: Durably stage poison, gap, or malformed message with raw payload and broker metadata
   * BEFORE deleting from SQS FIFO.
   */
  void stagePoisonMessage(PoisonRecord poison);

  List<PoisonRecord> listPoisonMessages(LaneKey laneKey);

  List<MutationBatch> listJournalBatches(LaneKey laneKey, long epoch);

  Optional<ReservationSnapshot> findJournaledReservation(UUID reservationId);

  Optional<ReservationSnapshot> findJournaledOperation(String operationId);

  List<ReservationSnapshot> enumeratePerformanceReservations(UUID performanceId);

  List<OutboxEventRecord> listOutboxEvents();

  List<OutboxEventRecord> listUnpublishedOutboxEvents(int limit);

  void markOutboxPublished(OutboxEventRecord record);

  /**
   * Conditionally claims an unpublished outbox item for {@code leaseSeconds} so multiple replicas
   * do not concurrently duplicate Kafka/SQS relay for the same outbox item.
   */
  default boolean tryClaimOutboxItem(
      OutboxEventRecord record, String ownerInstanceId, Instant now, int leaseSeconds) {
    return true;
  }

  /**
   * Records a per-item outbox relay failure and transitions the item out of the unpublished index
   * once {@code maxAttempts} is reached so a single poison item never starves healthy outbox items.
   */
  default int recordOutboxFailure(
      OutboxEventRecord record, String errorMessage, Instant now, int maxAttempts) {
    return 1;
  }

  default boolean isCommandGroupQuarantined(String groupKey) {
    return false;
  }

  default int incrementCommandRetryCount(
      String messageId, String groupKey, String errorMessage, Instant now) {
    return 1;
  }

  default void clearCommandRetryCount(String messageId) {}

  default void quarantineCommandGroup(
      String groupKey,
      String messageId,
      String commandType,
      String rawPayload,
      String reason,
      Instant now) {}

  void saveTransfer(EscrowTransfer transfer);

  Optional<EscrowTransfer> findTransfer(UUID transferId);

  default void savePerformanceCutoffs(PerformanceCutoffRecord cutoffs) {}

  default Optional<PerformanceCutoffRecord> findPerformanceCutoffs(UUID performanceId) {
    return Optional.empty();
  }
}
