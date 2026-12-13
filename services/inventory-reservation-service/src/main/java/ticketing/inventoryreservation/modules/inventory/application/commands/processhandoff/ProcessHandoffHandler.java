package ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import ticketing.inventoryreservation.modules.inventory.application.models.HandoffEnvelope;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalApplyOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryMetricsPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneGroupParallelRunnerPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneStateReconstructorPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;

/**
 * ADR-01 Async Inventory Persistence Worker:
 *
 * <ul>
 *   <li>Consumes ordered {@code MUTATION_BATCH}, {@code SEAL}, and {@code MALFORMED} envelopes from
 *       {@code inventory.persistence.fifo}.
 *   <li>Applies batches atomically into DynamoDB without live Redis sampling.
 *   <li>Periodically writes sequence-aligned certified snapshots derived strictly from durable
 *       journal history.
 *   <li>Durably stages malformed payloads, unresolved sequence gaps, hash mismatches, and
 *       conflicting duplicates with full raw payload + broker metadata AND quarantines unsafe lanes
 *       BEFORE deleting from SQS FIFO.
 *   <li>Never deletes a message whose persistence failed transiently or remains incomplete.
 * </ul>
 */
public final class ProcessHandoffHandler {
  public static final int DEFAULT_SNAPSHOT_INTERVAL = 50;
  private static final LaneGroupParallelRunnerPort SEQUENTIAL_RUNNER =
      new LaneGroupParallelRunnerPort() {
        @Override
        public <T> List<T> runAll(List<Supplier<T>> tasks) {
          List<T> out = new ArrayList<>(tasks.size());
          for (Supplier<T> task : tasks) {
            out.add(task.get());
          }
          return out;
        }
      };

  private final FifoHandoffQueuePort fifoQueue;
  private final InventoryJournalStorePort journalStore;
  private final LaneStateReconstructorPort reconstructor;
  private final InventoryIdGenerator idGenerator;
  private final Clock clock;
  private final int snapshotInterval;
  private final DurableMutationPublisherPort lagObserver;
  private final LaneGroupParallelRunnerPort laneGroupRunner;
  private final InventoryMetricsPort metrics;
  private final InventoryLaneEnginePort laneEngine;

  public ProcessHandoffHandler(
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      LaneStateReconstructorPort reconstructor,
      InventoryIdGenerator idGenerator,
      Clock clock) {
    this(
        fifoQueue,
        journalStore,
        reconstructor,
        idGenerator,
        clock,
        DEFAULT_SNAPSHOT_INTERVAL,
        null,
        SEQUENTIAL_RUNNER);
  }

  public ProcessHandoffHandler(
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      LaneStateReconstructorPort reconstructor,
      InventoryIdGenerator idGenerator,
      Clock clock,
      int snapshotInterval) {
    this(
        fifoQueue,
        journalStore,
        reconstructor,
        idGenerator,
        clock,
        snapshotInterval,
        null,
        SEQUENTIAL_RUNNER);
  }

  public ProcessHandoffHandler(
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      LaneStateReconstructorPort reconstructor,
      InventoryIdGenerator idGenerator,
      Clock clock,
      int snapshotInterval,
      DurableMutationPublisherPort lagObserver,
      LaneGroupParallelRunnerPort laneGroupRunner) {
    this(
        fifoQueue,
        journalStore,
        reconstructor,
        idGenerator,
        clock,
        snapshotInterval,
        lagObserver,
        laneGroupRunner,
        InventoryMetricsPort.NOOP);
  }

  public ProcessHandoffHandler(
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      LaneStateReconstructorPort reconstructor,
      InventoryIdGenerator idGenerator,
      Clock clock,
      int snapshotInterval,
      DurableMutationPublisherPort lagObserver,
      LaneGroupParallelRunnerPort laneGroupRunner,
      InventoryMetricsPort metrics) {
    this(
        fifoQueue,
        journalStore,
        reconstructor,
        idGenerator,
        clock,
        snapshotInterval,
        lagObserver,
        laneGroupRunner,
        metrics,
        null);
  }

  public ProcessHandoffHandler(
      FifoHandoffQueuePort fifoQueue,
      InventoryJournalStorePort journalStore,
      LaneStateReconstructorPort reconstructor,
      InventoryIdGenerator idGenerator,
      Clock clock,
      int snapshotInterval,
      DurableMutationPublisherPort lagObserver,
      LaneGroupParallelRunnerPort laneGroupRunner,
      InventoryMetricsPort metrics,
      InventoryLaneEnginePort laneEngine) {
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.reconstructor = Objects.requireNonNull(reconstructor, "reconstructor required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.snapshotInterval = Math.max(1, snapshotInterval);
    this.lagObserver = lagObserver;
    this.laneGroupRunner = laneGroupRunner == null ? SEQUENTIAL_RUNNER : laneGroupRunner;
    this.metrics = metrics == null ? InventoryMetricsPort.NOOP : metrics;
    this.laneEngine = laneEngine;
  }

  private record GroupOutcome(
      int applied, int duplicates, int seals, int poison, List<String> handlesToDelete) {}

  public ProcessHandoffResult execute(ProcessHandoffCommand command) {
    Objects.requireNonNull(command, "command required");
    List<HandoffEnvelope> envelopes = fifoQueue.receive(command.maxMessages());
    if (envelopes.isEmpty()) {
      return new ProcessHandoffResult(0, 0, 0, 0);
    }

    Map<String, List<HandoffEnvelope>> byGroup = new LinkedHashMap<>();
    for (HandoffEnvelope env : envelopes) {
      byGroup.computeIfAbsent(env.fifoGroupId(), k -> new ArrayList<>()).add(env);
    }

    List<Supplier<GroupOutcome>> groupTasks = new ArrayList<>(byGroup.size());
    for (List<HandoffEnvelope> group : byGroup.values()) {
      groupTasks.add(() -> processGroupSequentially(group));
    }

    List<GroupOutcome> outcomes = laneGroupRunner.runAll(groupTasks);
    int applied = 0;
    int duplicates = 0;
    int seals = 0;
    int poison = 0;
    List<String> allDeletes = new ArrayList<>(envelopes.size());
    for (GroupOutcome g : outcomes) {
      applied += g.applied();
      duplicates += g.duplicates();
      seals += g.seals();
      poison += g.poison();
      allDeletes.addAll(g.handlesToDelete());
    }
    if (!allDeletes.isEmpty()) {
      fifoQueue.deleteMessages(allDeletes);
    }
    return new ProcessHandoffResult(applied, duplicates, seals, poison);
  }

  private GroupOutcome processGroupSequentially(List<HandoffEnvelope> group) {
    int applied = 0;
    int duplicates = 0;
    int seals = 0;
    int poison = 0;
    List<String> handlesToDelete = new ArrayList<>(group.size());

    boolean completed = false;
    try {
      for (HandoffEnvelope env : group) {
        Instant now = clock.instant();
        if (env.malformed()) {
          LaneKey laneKey = env.laneKey();
          long epoch = journalStore.findLeaseFresh(laneKey).map(l -> l.epoch()).orElse(0L);
          journalStore.stagePoisonMessage(
              new PoisonRecord(
                  idGenerator.nextId().toString(),
                  laneKey,
                  epoch,
                  env.messageId(),
                  "MALFORMED_ENVELOPE:" + env.parseError(),
                  now,
                  env.fifoGroupId(),
                  env.deduplicationId(),
                  null,
                  null,
                  null,
                  env.rawPayload()));
          quarantineLaneIfActive(laneKey, now);
          handlesToDelete.add(env.receiptHandle());
          poison++;
          continue;
        }

        if (env.isSeal()) {
          JournalCheckpoint sealedCp = journalStore.applySeal(env.sealMarker(), now);
          if (!sealedCp.sealed()) {
            throw new InventoryDomainException(
                InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
                "Transient CAS contention sealing lane "
                    + env.sealMarker().laneKey().fifoGroupId());
          }
          handlesToDelete.add(env.receiptHandle());
          seals++;
          continue;
        }

        MutationBatch batch = env.mutationBatch();
        JournalApplyOutcome outcome = journalStore.applyOrderedBatch(batch, now);
        switch (outcome) {
          case APPLIED -> {
            if (lagObserver != null) {
              lagObserver.onJournalApplied(batch.laneKey(), batch.epoch(), batch.toSeq());
            }
            maybePersistPeriodicCertifiedSnapshot(batch, now);
            handlesToDelete.add(env.receiptHandle());
            applied++;
          }
          case DUPLICATE -> {
            if (lagObserver != null) {
              lagObserver.onJournalApplied(batch.laneKey(), batch.epoch(), batch.toSeq());
            }
            handlesToDelete.add(env.receiptHandle());
            duplicates++;
          }
          case STALE_POST_SEAL_REJECTED -> {
            journalStore.stagePoisonMessage(
                new PoisonRecord(
                    idGenerator.nextId().toString(),
                    batch.laneKey(),
                    batch.epoch(),
                    env.messageId(),
                    "STALE_POST_SEAL_OLD_EPOCH_BATCH",
                    now,
                    env.fifoGroupId(),
                    env.deduplicationId(),
                    batch.fromSeq(),
                    batch.toSeq(),
                    null,
                    env.rawPayload()));
            handlesToDelete.add(env.receiptHandle());
            poison++;
          }
          case GAP_DETECTED, HASH_MISMATCH, CONFLICTING_DUPLICATE, CORRUPT_BATCH -> {
            metrics.incrementConservationViolation();
            JournalCheckpoint cp =
                journalStore.getOrInitCheckpoint(batch.laneKey(), batch.epoch(), now);
            journalStore.stagePoisonMessage(
                new PoisonRecord(
                    idGenerator.nextId().toString(),
                    batch.laneKey(),
                    batch.epoch(),
                    env.messageId(),
                    outcome.name()
                        + ":from="
                        + batch.fromSeq()
                        + ":to="
                        + batch.toSeq()
                        + ":expected="
                        + (cp.lastAppliedSeq() + 1L),
                    now,
                    env.fifoGroupId(),
                    env.deduplicationId(),
                    batch.fromSeq(),
                    batch.toSeq(),
                    cp.lastAppliedSeq() + 1L,
                    env.rawPayload()));
            quarantineLaneIfActive(batch.laneKey(), now);
            handlesToDelete.add(env.receiptHandle());
            poison++;
          }
        }
      }
      completed = true;
      return new GroupOutcome(applied, duplicates, seals, poison, handlesToDelete);
    } finally {
      if (!completed && !handlesToDelete.isEmpty()) {
        fifoQueue.deleteMessages(handlesToDelete);
      }
    }
  }

  private void maybePersistPeriodicCertifiedSnapshot(MutationBatch batch, Instant now) {
    boolean crossedInterval =
        batch.fromSeq() == 1L
            || ((batch.fromSeq() - 1L) / snapshotInterval) < (batch.toSeq() / snapshotInterval);
    if (!crossedInterval) {
      return;
    }
    try {
      Optional<LaneStateSnapshot> existing =
          journalStore.findLatestCertifiedSnapshot(batch.laneKey());
      // Advance incrementally ONLY if existing snapshot directly precedes batch.fromSeq();
      // otherwise reconstruct cleanly from full durable journal of this epoch.
      if (existing.isPresent()
          && existing.get().epoch() == batch.epoch()
          && existing.get().sequence() == batch.fromSeq() - 1L
          && existing.get().endHash().equals(batch.priorHash())) {
        LaneStateSnapshot next = reconstructor.applyBatchToSnapshot(existing, batch, now);
        journalStore.saveCertifiedSnapshot(next);
        return;
      }
      List<MutationBatch> batches = journalStore.listJournalBatches(batch.laneKey(), batch.epoch());
      JournalCheckpoint syntheticCp =
          new JournalCheckpoint(
              batch.laneKey(),
              batch.epoch(),
              batch.toSeq(),
              batch.endHash(),
              true,
              batch.toSeq(),
              now);
      Optional<LaneStateSnapshot> priorEpochBase = existing.filter(s -> s.epoch() < batch.epoch());
      LaneStateSnapshot certified =
          reconstructor.reconstructAndVerify(
              batch.laneKey(), batch.epoch(), syntheticCp, priorEpochBase, batches, now);
      LaneStateSnapshot activeCertified =
          new LaneStateSnapshot(
              certified.laneKey(),
              certified.epoch(),
              certified.sequence(),
              certified.endHash(),
              LaneLifecycleState.ACTIVE,
              certified.categoryBuckets(),
              certified.offerPolicies(),
              certified.remainingQuotaByOffer(),
              certified.customerAllowanceUsed(),
              certified.activeGuardsByCustomer(),
              certified.permitBindings(),
              certified.reservations(),
              certified.appliedOperations(),
              certified.idempotencyRecords(),
              now);
      journalStore.saveCertifiedSnapshot(activeCertified);
    } catch (RuntimeException ex) {
      // Periodic snapshot optimization is non-authoritative; full journal remains authoritative.
      return;
    }
  }

  private void quarantineLaneIfActive(LaneKey laneKey, Instant now) {
    journalStore
        .findLeaseFresh(laneKey)
        .filter(
            l ->
                l.state() != LaneLifecycleState.QUARANTINED
                    && l.state() != LaneLifecycleState.CANCELLED)
        .ifPresent(
            l -> {
              bestEffortFenceLane(laneKey, l.epoch(), now);
              if (lagObserver != null) {
                lagObserver.resetLane(laneKey);
              }
              journalStore.transitionLaneState(
                  laneKey, l.epoch(), l.version(), l.state(), LaneLifecycleState.QUARANTINED, now);
            });
  }

  private void bestEffortFenceLane(LaneKey laneKey, long epoch, Instant now) {
    if (laneEngine == null) {
      return;
    }
    try {
      laneEngine.fenceLane(laneKey, epoch, now);
    } catch (RuntimeException ex) {
      return;
    }
  }
}
