package ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * ADR-01 Controlled Failover & Recovery Coordinator: ACTIVE -> FENCING -> SEALING -> REBUILDING ->
 * VERIFYING -> ACTIVE(newEpoch) / QUARANTINED. Enforces conservative old-lease expiry, same-group
 * SEAL, contiguous prefix verification, conservation check, and shadow rebuild with retained
 * dedupe/guard records before reopening.
 */
public final class RecoverLaneHandler {
  private final InventoryLaneEnginePort laneEngine;
  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryJournalStorePort journalStore;
  private final ProcessHandoffHandler handoffWorker;
  private final InventoryIdGenerator idGenerator;
  private final Clock clock;

  public RecoverLaneHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      ProcessHandoffHandler handoffWorker,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.handoffWorker = Objects.requireNonNull(handoffWorker, "handoffWorker required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public RecoverLaneResult handle(RecoverLaneCommand command) {
    Objects.requireNonNull(command, "command required");
    LaneKey laneKey = new LaneKey(command.performanceId(), command.laneId());
    Instant now = clock.instant();
    LaneLease oldLease =
        journalStore
            .findLease(laneKey)
            .orElseThrow(
                () ->
                    new InventoryDomainException(
                        InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
                        "No lease record exists for lane " + laneKey.fifoGroupId()));
    long oldEpoch = oldLease.epoch();

    // 1. Fence live lane and control plane (ACTIVE -> FENCING)
    if (oldLease.state() == LaneLifecycleState.ACTIVE) {
      journalStore.transitionLaneState(
          laneKey, oldEpoch, LaneLifecycleState.ACTIVE, LaneLifecycleState.FENCING, now);
      laneEngine.fenceLane(laneKey, oldEpoch, now);
    }

    // 2. Conservative old-lease expiry barrier (ADR-01: NEVER seal before oldLease expires)
    if (now.isBefore(oldLease.leaseNotAfter())) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Cannot seal old epoch "
              + oldEpoch
              + " before conservative lease expiry "
              + oldLease.leaseNotAfter());
    }

    // 3. FENCING -> SEALING & append same-group SEAL(lane, oldEpoch, sealId)
    journalStore.transitionLaneState(
        laneKey, oldEpoch, LaneLifecycleState.FENCING, LaneLifecycleState.SEALING, now);
    SealMarker seal = new SealMarker(laneKey, oldEpoch, idGenerator.nextId(), now);
    boolean sealAck = fifoQueue.sendSeal(seal, now);
    if (!sealAck) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
          "Failed to enqueue SEAL marker for lane " + laneKey.fifoGroupId());
    }

    // 4. Drain all pre-seal ordered records through Persistence Worker until sealed
    for (int i = 0; i < 64; i++) {
      handoffWorker.handle(new ProcessHandoffCommand(32));
      JournalCheckpoint cp = journalStore.getOrInitCheckpoint(laneKey, oldEpoch, clock.instant());
      if (cp.sealed()) {
        break;
      }
    }
    JournalCheckpoint checkpoint =
        journalStore.getOrInitCheckpoint(laneKey, oldEpoch, clock.instant());
    if (!checkpoint.sealed()) {
      journalStore.transitionLaneState(
          laneKey, oldEpoch, LaneLifecycleState.SEALING, LaneLifecycleState.QUARANTINED, now);
      return new RecoverLaneResult(
          command.performanceId(),
          command.laneId(),
          oldEpoch,
          oldEpoch,
          checkpoint.lastAppliedSeq(),
          LaneLifecycleState.QUARANTINED,
          "Failed to observe durable SEAL on old epoch");
    }

    // 5. SEALING -> REBUILDING -> VERIFYING: certify contiguous prefix & conservation
    journalStore.transitionLaneState(
        laneKey, oldEpoch, LaneLifecycleState.SEALING, LaneLifecycleState.REBUILDING, now);
    List<MutationBatch> journalBatches = journalStore.listJournalBatches(laneKey, oldEpoch);
    long expectedSeq = 1L;
    String expectedPriorHash = "GENESIS";
    for (MutationBatch b : journalBatches) {
      if (b.fromSeq() != expectedSeq || !expectedPriorHash.equals(b.priorHash())) {
        journalStore.transitionLaneState(
            laneKey, oldEpoch, LaneLifecycleState.REBUILDING, LaneLifecycleState.QUARANTINED, now);
        return new RecoverLaneResult(
            command.performanceId(),
            command.laneId(),
            oldEpoch,
            oldEpoch,
            checkpoint.lastAppliedSeq(),
            LaneLifecycleState.QUARANTINED,
            "Journal contiguity or hash chain verification failed at seq " + expectedSeq);
      }
      expectedSeq = b.toSeq() + 1;
      expectedPriorHash = b.endHash();
    }

    journalStore.transitionLaneState(
        laneKey, oldEpoch, LaneLifecycleState.REBUILDING, LaneLifecycleState.VERIFYING, now);
    Optional<LaneStateSnapshot> certifiedOpt = journalStore.findLatestCertifiedSnapshot(laneKey);
    if (certifiedOpt.isEmpty()) {
      journalStore.transitionLaneState(
          laneKey, oldEpoch, LaneLifecycleState.VERIFYING, LaneLifecycleState.QUARANTINED, now);
      return new RecoverLaneResult(
          command.performanceId(),
          command.laneId(),
          oldEpoch,
          oldEpoch,
          checkpoint.lastAppliedSeq(),
          LaneLifecycleState.QUARANTINED,
          "Missing certified snapshot for rebuild");
    }
    LaneStateSnapshot certified = certifiedOpt.get();
    for (CategoryBucket bucket : certified.categoryBuckets().values()) {
      CategoryBucket.assertConserved(
          bucket.categoryId(),
          bucket.effectiveCapacity(),
          bucket.generalAvailable(),
          bucket.dedicatedAvailableByOffer(),
          bucket.held(),
          bucket.sold(),
          bucket.retired(),
          bucket.inTransit());
    }

    // 6. Activate newEpoch = oldEpoch + 1 and rebuild Redis lane atomically
    LaneLease newLease =
        journalStore.activateNewEpochLease(
            laneKey,
            oldEpoch,
            command.newOwnerInstanceId(),
            clock.instant(),
            command.newLeaseSeconds());
    laneEngine.rebuildAndActivateLane(certified, newLease.epoch(), clock.instant());

    return new RecoverLaneResult(
        command.performanceId(),
        command.laneId(),
        oldEpoch,
        newLease.epoch(),
        checkpoint.lastAppliedSeq(),
        LaneLifecycleState.ACTIVE,
        "Verified rebuild completed and activated epoch " + newLease.epoch());
  }
}
