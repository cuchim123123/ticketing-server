package ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffResult;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryMetricsPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneStateReconstructorPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * ADR-01 Controlled, Resumable & Idempotent Failover Recovery Coordinator: {@code ACTIVE -> FENCING
 * -> SEALING -> REBUILDING -> VERIFYING -> ACTIVE(oldEpoch + 1)} (or {@code QUARANTINED} on any
 * unverifiable state).
 */
public final class RecoverLaneHandler {
  public static final Duration DEFAULT_CLOCK_SKEW_MARGIN = Duration.ofSeconds(2);
  private static final int MAX_EMPTY_DRAIN_ROUNDS = 16;
  private static final int MAX_TOTAL_DRAIN_ROUNDS = 512;
  private static final int RECOVERY_CLAIM_LEASE_SECONDS = 30;

  private final InventoryLaneEnginePort laneEngine;
  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryJournalStorePort journalStore;
  private final ProcessHandoffHandler handoffWorker;
  private final LaneStateReconstructorPort reconstructor;
  private final DurableMutationPublisherPort publisher;
  private final InventoryIdGenerator idGenerator;
  private final Duration clockSkewMargin;
  private final Clock clock;
  private final InventoryMetricsPort metrics;

  public RecoverLaneHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      ProcessHandoffHandler handoffWorker,
      LaneStateReconstructorPort reconstructor,
      DurableMutationPublisherPort publisher,
      InventoryIdGenerator idGenerator,
      Duration clockSkewMargin,
      Clock clock) {
    this(
        laneEngine,
        fifoQueue,
        journalStore,
        handoffWorker,
        reconstructor,
        publisher,
        idGenerator,
        clockSkewMargin,
        clock,
        InventoryMetricsPort.NOOP);
  }

  public RecoverLaneHandler(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      ProcessHandoffHandler handoffWorker,
      LaneStateReconstructorPort reconstructor,
      DurableMutationPublisherPort publisher,
      InventoryIdGenerator idGenerator,
      Duration clockSkewMargin,
      Clock clock,
      InventoryMetricsPort metrics) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.handoffWorker = Objects.requireNonNull(handoffWorker, "handoffWorker required");
    this.reconstructor = Objects.requireNonNull(reconstructor, "reconstructor required");
    this.publisher = Objects.requireNonNull(publisher, "publisher required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.clockSkewMargin = Objects.requireNonNull(clockSkewMargin, "clockSkewMargin required");
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.metrics = metrics == null ? InventoryMetricsPort.NOOP : metrics;
  }

  public RecoverLaneResult execute(RecoverLaneCommand command) {
    Objects.requireNonNull(command, "command required");
    LaneKey laneKey = new LaneKey(command.performanceId(), command.laneId());
    publisher.resetLane(laneKey);

    LaneLease lease = requireFreshLease(laneKey);
    long oldEpoch = lease.epoch();
    Instant now = clock.instant();

    if (lease.state() == LaneLifecycleState.QUARANTINED
        || lease.state() == LaneLifecycleState.CANCELLED) {
      JournalCheckpoint cp = journalStore.getOrInitCheckpoint(laneKey, oldEpoch, now);
      String detail =
          lease.state() == LaneLifecycleState.CANCELLED
              ? "Lane is permanently CANCELLED and will never be recovered or reactivated"
              : "Lane is already QUARANTINED and requires operator remediation";
      return result(command, oldEpoch, oldEpoch, cp.lastAppliedSeq(), lease.state(), detail);
    }

    // Reject concurrent peer recovery while another replica holds an active recovery claim.
    if (isActiveRecoveryState(lease.state())
        && !command.newOwnerInstanceId().equals(lease.ownerInstanceId())
        && now.isBefore(lease.leaseNotAfter().plus(clockSkewMargin))) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Peer replica " + lease.ownerInstanceId() + " holds active recovery claim on " + laneKey);
    }

    // Step 1: ACTIVE -> FENCING
    if (lease.state() == LaneLifecycleState.ACTIVE) {
      LaneLease afterFence = advanceActiveToFencingOrDetectRecovered(laneKey, lease, now);
      if (afterFence.epoch() > oldEpoch && afterFence.state() == LaneLifecycleState.ACTIVE) {
        return alreadyRecovered(command, laneKey, oldEpoch, afterFence.epoch(), now);
      }
      bestEffortFenceRedis(laneKey, oldEpoch, now);
      lease = afterFence;
    }

    // Step 2: Conservative old-lease expiry + clock-skew safety barrier
    Instant safeSealTime = lease.leaseNotAfter().plus(clockSkewMargin);
    if (lease.state() == LaneLifecycleState.FENCING && now.isBefore(safeSealTime)) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Cannot seal old epoch " + oldEpoch + " before " + safeSealTime);
    }

    // Step 3: Exclusively claim FENCING -> SEALING -> drain deterministic SEAL -> REBUILDING
    if (lease.state() == LaneLifecycleState.FENCING) {
      lease =
          claimOrAdvanceRecoveryOrDetectRecovered(
              laneKey, lease, LaneLifecycleState.FENCING, LaneLifecycleState.SEALING, command);
      if (lease.epoch() > oldEpoch && lease.state() == LaneLifecycleState.ACTIVE) {
        return alreadyRecovered(command, laneKey, oldEpoch, lease.epoch(), now);
      }
    }
    if (lease.state() == LaneLifecycleState.SEALING) {
      JournalCheckpoint sealedCp = enqueueAndDrainSeal(laneKey, oldEpoch);
      if (!sealedCp.sealed() || hasUnresolvedPoison(laneKey, oldEpoch)) {
        String msg =
            !sealedCp.sealed()
                ? "Failed to observe durable SEAL on old epoch " + oldEpoch
                : "Unresolved poison records exist on old epoch " + oldEpoch;
        return quarantineAndReturn(command, laneKey, lease, sealedCp.lastAppliedSeq(), msg);
      }
      lease =
          claimOrAdvanceRecoveryOrDetectRecovered(
              laneKey, lease, LaneLifecycleState.SEALING, LaneLifecycleState.REBUILDING, command);
    }

    // Step 4: Deterministic full paginated journal replay & verification
    JournalCheckpoint sealedCheckpoint =
        journalStore.getOrInitCheckpoint(laneKey, oldEpoch, clock.instant());
    if (!sealedCheckpoint.sealed() || hasUnresolvedPoison(laneKey, oldEpoch)) {
      return quarantineAndReturn(
          command,
          laneKey,
          lease,
          sealedCheckpoint.lastAppliedSeq(),
          "Sealed checkpoint missing or unresolved poison exists on old epoch " + oldEpoch);
    }

    LaneStateSnapshot reconstructed;
    try {
      List<MutationBatch> journalBatches = journalStore.listJournalBatches(laneKey, oldEpoch);
      Optional<LaneStateSnapshot> certifiedBase = journalStore.findLatestCertifiedSnapshot(laneKey);
      reconstructed =
          reconstructor.reconstructAndVerify(
              laneKey, oldEpoch, sealedCheckpoint, certifiedBase, journalBatches, clock.instant());
    } catch (InventoryDomainException | IllegalArgumentException ex) {
      metrics.incrementConservationViolation();
      return quarantineAndReturn(
          command,
          laneKey,
          lease,
          sealedCheckpoint.lastAppliedSeq(),
          "Deterministic journal replay/verification failed: " + ex.getMessage());
    }

    if (lease.state() == LaneLifecycleState.REBUILDING) {
      lease =
          claimOrAdvanceRecoveryOrDetectRecovered(
              laneKey, lease, LaneLifecycleState.REBUILDING, LaneLifecycleState.VERIFYING, command);
    }

    // Step 5: Shadow rebuild in Redis & independent read-back verify BEFORE activation
    long newEpoch = oldEpoch + 1L;
    try {
      laneEngine.rebuildShadowLane(
          reconstructed, newEpoch, command.newOwnerInstanceId(), clock.instant());
      if (!laneEngine.verifyRebuiltLane(reconstructed, newEpoch)) {
        metrics.incrementConservationViolation();
        return quarantineAndReturn(
            command,
            laneKey,
            lease,
            sealedCheckpoint.lastAppliedSeq(),
            "Redis shadow rebuild verification failed for epoch " + newEpoch);
      }
    } catch (RuntimeException ex) {
      return quarantineAndReturn(
          command,
          laneKey,
          lease,
          sealedCheckpoint.lastAppliedSeq(),
          "Redis shadow rebuild error: " + ex.getMessage());
    }

    journalStore.saveCertifiedSnapshot(reconstructed);

    // Step 6: Atomically activate newEpoch in DynamoDB and flip Redis VERIFYING -> ACTIVE
    LaneLease newLease =
        journalStore.activateNewEpochLease(
            laneKey,
            oldEpoch,
            lease.version(),
            command.newOwnerInstanceId(),
            command.newOwnerEndpoint(),
            clock.instant(),
            command.newLeaseSeconds());
    laneEngine.activateRebuiltLane(
        laneKey, newLease.epoch(), command.newOwnerInstanceId(), clock.instant());

    return result(
        command,
        oldEpoch,
        newLease.epoch(),
        sealedCheckpoint.lastAppliedSeq(),
        LaneLifecycleState.ACTIVE,
        "Verified rebuild completed and activated epoch " + newLease.epoch());
  }

  private JournalCheckpoint enqueueAndDrainSeal(LaneKey laneKey, long oldEpoch) {
    JournalCheckpoint preSealCp =
        journalStore.getOrInitCheckpoint(laneKey, oldEpoch, clock.instant());
    if (preSealCp.sealed()) {
      return preSealCp;
    }
    UUID sealId = idGenerator.deterministicUuid("seal:" + laneKey.fifoGroupId() + ":e" + oldEpoch);
    boolean sealAck =
        fifoQueue.sendSeal(
            new SealMarker(laneKey, oldEpoch, sealId, clock.instant()), clock.instant());
    if (!sealAck) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
          "Failed to enqueue SEAL marker for lane " + laneKey.fifoGroupId());
    }

    int emptyRounds = 0;
    for (int round = 0; round < MAX_TOTAL_DRAIN_ROUNDS; round++) {
      ProcessHandoffResult drained = handoffWorker.execute(new ProcessHandoffCommand(32));
      JournalCheckpoint cp = journalStore.getOrInitCheckpoint(laneKey, oldEpoch, clock.instant());
      if (cp.sealed()) {
        return cp;
      }
      int processed =
          drained.appliedBatches()
              + drained.duplicateBatches()
              + drained.sealsProcessed()
              + drained.poisonStaged();
      if (processed == 0 && ++emptyRounds >= MAX_EMPTY_DRAIN_ROUNDS) {
        return cp;
      }
      if (processed > 0) {
        emptyRounds = 0;
      }
    }
    return journalStore.getOrInitCheckpoint(laneKey, oldEpoch, clock.instant());
  }

  private LaneLease advanceActiveToFencingOrDetectRecovered(
      LaneKey laneKey, LaneLease current, Instant now) {
    boolean transitioned =
        journalStore.transitionLaneState(
            laneKey,
            current.epoch(),
            current.version(),
            LaneLifecycleState.ACTIVE,
            LaneLifecycleState.FENCING,
            now);
    LaneLease refreshed = requireFreshLease(laneKey);
    if (transitioned
        || refreshed.state() == LaneLifecycleState.FENCING
        || (refreshed.epoch() > current.epoch()
            && refreshed.state() == LaneLifecycleState.ACTIVE)) {
      return refreshed;
    }
    throw new InventoryDomainException(
        InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
        "Peer replica already advancing recovery on lane " + laneKey.fifoGroupId());
  }

  private static boolean isActiveRecoveryState(LaneLifecycleState state) {
    return state == LaneLifecycleState.SEALING
        || state == LaneLifecycleState.REBUILDING
        || state == LaneLifecycleState.VERIFYING;
  }

  private RecoverLaneResult alreadyRecovered(
      RecoverLaneCommand cmd, LaneKey laneKey, long oldEpoch, long newEpoch, Instant now) {
    JournalCheckpoint prevCp = journalStore.getOrInitCheckpoint(laneKey, oldEpoch, now);
    return result(
        cmd,
        oldEpoch,
        newEpoch,
        prevCp.lastAppliedSeq(),
        LaneLifecycleState.ACTIVE,
        "Lane already recovered to epoch " + newEpoch);
  }

  private LaneLease claimOrAdvanceRecoveryOrDetectRecovered(
      LaneKey laneKey,
      LaneLease current,
      LaneLifecycleState from,
      LaneLifecycleState to,
      RecoverLaneCommand command) {
    boolean transitioned =
        journalStore.claimOrAdvanceRecoveryState(
            laneKey,
            current.epoch(),
            current.version(),
            from,
            to,
            command.newOwnerInstanceId(),
            command.newOwnerEndpoint(),
            clock.instant(),
            RECOVERY_CLAIM_LEASE_SECONDS);
    LaneLease refreshed = requireFreshLease(laneKey);
    if (transitioned
        || (refreshed.epoch() > current.epoch()
            && refreshed.state() == LaneLifecycleState.ACTIVE)) {
      return refreshed;
    }
    throw new InventoryDomainException(
        InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
        "Exclusive recovery conflict on " + from + " -> " + to + " for " + laneKey.fifoGroupId());
  }

  private boolean hasUnresolvedPoison(LaneKey laneKey, long oldEpoch) {
    for (PoisonRecord p : journalStore.listPoisonMessages(laneKey)) {
      if (p.epoch() == oldEpoch && !"STALE_POST_SEAL_OLD_EPOCH_BATCH".equals(p.reason())) {
        return true;
      }
    }
    return false;
  }

  private void bestEffortFenceRedis(LaneKey laneKey, long oldEpoch, Instant now) {
    try {
      laneEngine.fenceLane(laneKey, oldEpoch, now);
    } catch (RuntimeException ex) {
      return;
    }
  }

  private LaneLease requireFreshLease(LaneKey laneKey) {
    return journalStore
        .findLeaseFresh(laneKey)
        .orElseThrow(
            () ->
                new InventoryDomainException(
                    InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
                    "No control-plane lease exists for lane " + laneKey.fifoGroupId()));
  }

  private RecoverLaneResult quarantineAndReturn(
      RecoverLaneCommand command,
      LaneKey laneKey,
      LaneLease currentLease,
      long sealedSeq,
      String detail) {
    Instant now = clock.instant();
    bestEffortFenceRedis(laneKey, currentLease.epoch(), now);
    journalStore.transitionLaneState(
        laneKey,
        currentLease.epoch(),
        currentLease.version(),
        currentLease.state(),
        LaneLifecycleState.QUARANTINED,
        now);
    return result(
        command,
        currentLease.epoch(),
        currentLease.epoch(),
        sealedSeq,
        LaneLifecycleState.QUARANTINED,
        detail);
  }

  private static RecoverLaneResult result(
      RecoverLaneCommand command,
      long oldEpoch,
      long newEpoch,
      long sealedSeq,
      LaneLifecycleState state,
      String detail) {
    return new RecoverLaneResult(
        command.performanceId(), command.laneId(), oldEpoch, newEpoch, sealedSeq, state, detail);
  }
}
