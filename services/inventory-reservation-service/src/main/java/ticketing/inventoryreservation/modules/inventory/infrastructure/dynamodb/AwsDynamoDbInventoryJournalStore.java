package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalApplyOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.PerformanceCutoffRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.EscrowTransfer;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * Thin facade composing the four focused DynamoDB consistency adapters ({@link DynamoDbLeaseStore},
 * {@link DynamoDbJournalTransactionApplier}, {@link DynamoDbOutboxStore}, and {@link
 * DynamoDbRecoveryStore}) with zero global JVM synchronization.
 */
public final class AwsDynamoDbInventoryJournalStore implements InventoryJournalStorePort {
  private final DynamoDbLeaseStore leaseStore;
  private final DynamoDbJournalTransactionApplier journalApplier;
  private final DynamoDbOutboxStore outboxStore;
  private final DynamoDbRecoveryStore recoveryStore;

  public AwsDynamoDbInventoryJournalStore(
      DynamoDbLeaseStore leaseStore,
      DynamoDbJournalTransactionApplier journalApplier,
      DynamoDbOutboxStore outboxStore,
      DynamoDbRecoveryStore recoveryStore) {
    this.leaseStore = Objects.requireNonNull(leaseStore, "leaseStore required");
    this.journalApplier = Objects.requireNonNull(journalApplier, "journalApplier required");
    this.outboxStore = Objects.requireNonNull(outboxStore, "outboxStore required");
    this.recoveryStore = Objects.requireNonNull(recoveryStore, "recoveryStore required");
  }

  @Override
  public LaneLease acquireInitialLease(
      LaneKey laneKey, String ownerInstanceId, Instant now, int leaseSeconds) {
    return leaseStore.acquireInitialLease(laneKey, ownerInstanceId, now, leaseSeconds);
  }

  @Override
  public LaneLease acquireInitialLease(
      LaneKey laneKey,
      String ownerInstanceId,
      String ownerEndpoint,
      Instant now,
      int leaseSeconds) {
    return leaseStore.acquireInitialLease(
        laneKey, ownerInstanceId, ownerEndpoint, now, leaseSeconds);
  }

  @Override
  public Optional<LaneLease> findLeaseFresh(LaneKey laneKey) {
    return leaseStore.findLeaseFresh(laneKey);
  }

  @Override
  public List<LaneLease> listAllLeases() {
    return leaseStore.listAllLeases();
  }

  @Override
  public Optional<LaneLease> renewOwnedLease(
      LaneLease currentLease, Instant now, int leaseSeconds) {
    return leaseStore.renewOwnedLease(currentLease, now, leaseSeconds);
  }

  @Override
  public boolean transitionLaneState(
      LaneKey laneKey,
      long expectedEpoch,
      long expectedVersion,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      Instant now) {
    return leaseStore.transitionLaneState(
        laneKey, expectedEpoch, expectedVersion, expectedCurrentState, nextState, now);
  }

  @Override
  public boolean claimOrAdvanceRecoveryState(
      LaneKey laneKey,
      long expectedEpoch,
      long expectedVersion,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      String recoveryOwnerInstanceId,
      String recoveryOwnerEndpoint,
      Instant now,
      int recoveryLeaseSeconds) {
    return leaseStore.claimOrAdvanceRecoveryState(
        laneKey,
        expectedEpoch,
        expectedVersion,
        expectedCurrentState,
        nextState,
        recoveryOwnerInstanceId,
        recoveryOwnerEndpoint,
        now,
        recoveryLeaseSeconds);
  }

  @Override
  public LaneLease activateNewEpochLease(
      LaneKey laneKey,
      long oldEpoch,
      long expectedVersion,
      String newOwnerInstanceId,
      Instant now,
      int leaseSeconds) {
    return leaseStore.activateNewEpochLease(
        laneKey, oldEpoch, expectedVersion, newOwnerInstanceId, now, leaseSeconds);
  }

  @Override
  public LaneLease activateNewEpochLease(
      LaneKey laneKey,
      long oldEpoch,
      long expectedVersion,
      String newOwnerInstanceId,
      String newOwnerEndpoint,
      Instant now,
      int leaseSeconds) {
    return leaseStore.activateNewEpochLease(
        laneKey,
        oldEpoch,
        expectedVersion,
        newOwnerInstanceId,
        newOwnerEndpoint,
        now,
        leaseSeconds);
  }

  @Override
  public void saveCertifiedSnapshot(LaneStateSnapshot snapshot) {
    recoveryStore.saveCertifiedSnapshot(snapshot);
  }

  @Override
  public Optional<LaneStateSnapshot> findLatestCertifiedSnapshot(LaneKey laneKey) {
    return recoveryStore.findLatestCertifiedSnapshot(laneKey);
  }

  @Override
  public JournalCheckpoint getOrInitCheckpoint(LaneKey laneKey, long epoch, Instant now) {
    return journalApplier.getOrInitCheckpoint(laneKey, epoch, now);
  }

  @Override
  public JournalApplyOutcome applyOrderedBatch(MutationBatch batch, Instant now) {
    return journalApplier.applyOrderedBatch(batch, now);
  }

  @Override
  public JournalCheckpoint applySeal(SealMarker seal, Instant now) {
    return journalApplier.applySeal(seal, now);
  }

  @Override
  public void stagePoisonMessage(PoisonRecord poison) {
    recoveryStore.stagePoisonMessage(poison);
  }

  @Override
  public List<PoisonRecord> listPoisonMessages(LaneKey laneKey) {
    return recoveryStore.listPoisonMessages(laneKey);
  }

  @Override
  public List<MutationBatch> listJournalBatches(LaneKey laneKey, long epoch) {
    return recoveryStore.listJournalBatches(laneKey, epoch);
  }

  @Override
  public Optional<ReservationSnapshot> findJournaledReservation(UUID reservationId) {
    return recoveryStore.findJournaledReservation(reservationId);
  }

  @Override
  public Optional<ReservationSnapshot> findJournaledOperation(String operationId) {
    return recoveryStore.findJournaledOperation(operationId);
  }

  @Override
  public List<ReservationSnapshot> enumeratePerformanceReservations(UUID performanceId) {
    return recoveryStore.enumeratePerformanceReservations(performanceId);
  }

  @Override
  public List<OutboxEventRecord> listOutboxEvents() {
    return outboxStore.listAll();
  }

  @Override
  public List<OutboxEventRecord> listUnpublishedOutboxEvents(int limit) {
    return outboxStore.listUnpublished(limit);
  }

  @Override
  public void markOutboxPublished(OutboxEventRecord record) {
    outboxStore.markPublished(record);
  }

  @Override
  public boolean tryClaimOutboxItem(
      OutboxEventRecord record, String ownerInstanceId, Instant now, int leaseSeconds) {
    return outboxStore.tryClaimItem(record, ownerInstanceId, now, leaseSeconds);
  }

  @Override
  public int recordOutboxFailure(
      OutboxEventRecord record, String errorMessage, Instant now, int maxAttempts) {
    return outboxStore.recordFailure(record, errorMessage, now, maxAttempts);
  }

  @Override
  public boolean isCommandGroupQuarantined(String groupKey) {
    return recoveryStore.isCommandGroupQuarantined(groupKey);
  }

  @Override
  public int incrementCommandRetryCount(
      String messageId, String groupKey, String errorMessage, Instant now) {
    return recoveryStore.incrementCommandRetryCount(messageId, groupKey, errorMessage, now);
  }

  @Override
  public void clearCommandRetryCount(String messageId) {
    recoveryStore.clearCommandRetryCount(messageId);
  }

  @Override
  public void quarantineCommandGroup(
      String groupKey,
      String messageId,
      String commandType,
      String rawPayload,
      String reason,
      Instant now) {
    recoveryStore.quarantineCommandGroup(groupKey, messageId, commandType, rawPayload, reason, now);
  }

  @Override
  public void saveTransfer(EscrowTransfer transfer) {
    recoveryStore.saveTransfer(transfer);
  }

  @Override
  public Optional<EscrowTransfer> findTransfer(UUID transferId) {
    return recoveryStore.findTransfer(transferId);
  }

  @Override
  public void savePerformanceCutoffs(PerformanceCutoffRecord cutoffs) {
    recoveryStore.savePerformanceCutoffs(cutoffs);
  }

  @Override
  public Optional<PerformanceCutoffRecord> findPerformanceCutoffs(UUID performanceId) {
    return recoveryStore.findPerformanceCutoffs(performanceId);
  }
}
