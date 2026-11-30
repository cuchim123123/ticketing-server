package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.EscrowTransfer;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * Inventory-owned DynamoDB control plane, ordered journal, reservation state, outbox, and poison
 * staging.
 */
public interface InventoryJournalStorePort {
  LaneLease acquireOrGetActiveLease(
      LaneKey laneKey, String ownerInstanceId, Instant now, int leaseSeconds);

  Optional<LaneLease> findLease(LaneKey laneKey);

  boolean transitionLaneState(
      LaneKey laneKey,
      long expectedEpoch,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      Instant now);

  LaneLease activateNewEpochLease(
      LaneKey laneKey, long oldEpoch, String newOwnerInstanceId, Instant now, int leaseSeconds);

  void saveCertifiedSnapshot(LaneStateSnapshot snapshot);

  Optional<LaneStateSnapshot> findLatestCertifiedSnapshot(LaneKey laneKey);

  JournalCheckpoint getOrInitCheckpoint(LaneKey laneKey, long epoch, Instant now);

  /**
   * Atomically verifies contiguous sequence & hash chain, appends journal records, updates
   * reservation/operation records, and appends integration outbox events.
   */
  String applyOrderedBatch(
      MutationBatch batch, LaneStateSnapshot latestSnapshotIfAvailable, Instant now);

  /**
   * Processes same-group SEAL(lane, oldEpoch, sealId): closes old epoch so any subsequent unseen
   * old-epoch batch is deterministically rejected.
   */
  JournalCheckpoint applySeal(SealMarker seal, Instant now);

  /**
   * ADR-01: Durably stage poison or corrupted message in DynamoDB BEFORE deleting from SQS FIFO.
   */
  void stagePoisonMessage(PoisonRecord poison);

  List<PoisonRecord> listPoisonMessages(LaneKey laneKey);

  List<MutationBatch> listJournalBatches(LaneKey laneKey, long epoch);

  Optional<ReservationSnapshot> findJournaledReservation(UUID reservationId);

  Optional<ReservationSnapshot> findJournaledOperation(String operationId);

  List<ReservationSnapshot> enumeratePerformanceReservations(UUID performanceId);

  List<OutboxEventRecord> listOutboxEvents();

  void saveTransfer(EscrowTransfer transfer);

  Optional<EscrowTransfer> findTransfer(UUID transferId);
}
