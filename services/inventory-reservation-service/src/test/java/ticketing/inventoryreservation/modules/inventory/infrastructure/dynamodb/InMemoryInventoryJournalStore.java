package ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalApplyOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.PerformanceCutoffRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.EscrowTransfer;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.MutationChainVerifier;

/**
 * In-memory DynamoDB-semantics journal, transactional batch applier, poison staging, and
 * deterministic outbox store for {@code @Profile("test")} execution (per-lane locks, zero global
 * JVM synchronization).
 */
public final class InMemoryInventoryJournalStore implements InventoryJournalStorePort {
  private final MutationChainVerifier chainVerifier;
  private final DynamoDbJournalItemCodec codec;
  private final InMemoryLeaseTable leaseTable = new InMemoryLeaseTable();

  private final Map<LaneKey, ReentrantLock> laneLocks = new ConcurrentHashMap<>();
  private final Map<String, JournalCheckpoint> checkpoints = new ConcurrentHashMap<>();
  private final Map<String, List<MutationBatch>> journalByLaneEpoch = new ConcurrentHashMap<>();
  private final Map<String, Map<Long, MutationRecord>> recordsByLaneEpochSeq =
      new ConcurrentHashMap<>();
  private final Map<LaneKey, LaneStateSnapshot> certifiedSnapshots = new ConcurrentHashMap<>();
  private final Map<UUID, ReservationSnapshot> reservations = new ConcurrentHashMap<>();
  private final Map<String, ReservationSnapshot> operations = new ConcurrentHashMap<>();
  private final Map<LaneKey, List<PoisonRecord>> poisonStaging = new ConcurrentHashMap<>();
  private final Map<UUID, OutboxEventRecord> outboxById = new ConcurrentHashMap<>();
  private final Set<UUID> publishedOutboxIds = ConcurrentHashMap.newKeySet();
  private final Set<UUID> poisonedOutboxIds = ConcurrentHashMap.newKeySet();
  private final Map<UUID, OutboxLease> outboxLeases = new ConcurrentHashMap<>();
  private final Map<UUID, Integer> outboxFailures = new ConcurrentHashMap<>();
  private final Set<String> quarantinedCommandGroups = ConcurrentHashMap.newKeySet();
  private final Map<String, Integer> commandRetryCounts = new ConcurrentHashMap<>();
  private final Map<String, List<String>> quarantinedCommandPayloads = new ConcurrentHashMap<>();
  private final Map<UUID, EscrowTransfer> transfers = new ConcurrentHashMap<>();
  private final Map<UUID, PerformanceCutoffRecord> performanceCutoffs = new ConcurrentHashMap<>();

  private record OutboxLease(String owner, Instant until) {}

  private final AtomicReference<String> failNextBeforeCommitReason = new AtomicReference<>();
  private final AtomicReference<String> failNextAfterCommitReason = new AtomicReference<>();
  private final AtomicLong transactionCount = new AtomicLong();
  private final AtomicLong totalAppliedRecords = new AtomicLong();

  public InMemoryInventoryJournalStore(HashPort hashPort, ObjectMapper objectMapper) {
    this.chainVerifier = new MutationChainVerifier(Objects.requireNonNull(hashPort, "hashPort"));
    this.codec = new DynamoDbJournalItemCodec(Objects.requireNonNull(objectMapper, "objectMapper"));
  }

  public void injectFailNextTransactionBeforeCommit(String reason) {
    failNextBeforeCommitReason.set(reason == null ? "INJECTED_PRE_COMMIT" : reason);
  }

  public void injectFailNextTransactionAfterCommit(String reason) {
    failNextAfterCommitReason.set(reason == null ? "INJECTED_POST_COMMIT" : reason);
  }

  public void forceReplaceLease(LaneLease replacement) {
    leaseTable.forceReplaceLease(replacement);
  }

  public long transactionCount() {
    return transactionCount.get();
  }

  public long totalAppliedRecordCount() {
    return totalAppliedRecords.get();
  }

  @Override
  public LaneLease acquireInitialLease(
      LaneKey laneKey, String ownerInstanceId, Instant now, int leaseSeconds) {
    return leaseTable.acquireInitialLease(laneKey, ownerInstanceId, now, leaseSeconds);
  }

  @Override
  public LaneLease acquireInitialLease(
      LaneKey laneKey,
      String ownerInstanceId,
      String ownerEndpoint,
      Instant now,
      int leaseSeconds) {
    return leaseTable.acquireInitialLease(
        laneKey, ownerInstanceId, ownerEndpoint, now, leaseSeconds);
  }

  @Override
  public Optional<LaneLease> findLeaseFresh(LaneKey laneKey) {
    return leaseTable.findLeaseFresh(laneKey);
  }

  @Override
  public List<LaneLease> listAllLeases() {
    return leaseTable.listAllLeases();
  }

  @Override
  public Optional<LaneLease> renewOwnedLease(
      LaneLease currentLease, Instant now, int leaseSeconds) {
    return leaseTable.renewOwnedLease(currentLease, now, leaseSeconds);
  }

  @Override
  public boolean transitionLaneState(
      LaneKey laneKey,
      long expectedEpoch,
      long expectedVersion,
      LaneLifecycleState expectedCurrentState,
      LaneLifecycleState nextState,
      Instant now) {
    return leaseTable.transitionLaneState(
        laneKey, expectedEpoch, expectedVersion, expectedCurrentState, nextState);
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
    return leaseTable.claimOrAdvanceRecoveryState(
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
    return leaseTable.activateNewEpochLease(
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
    return leaseTable.activateNewEpochLease(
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
    ReentrantLock lock = lockFor(snapshot.laneKey());
    lock.lock();
    try {
      LaneStateSnapshot existing = certifiedSnapshots.get(snapshot.laneKey());
      if (existing == null
          || snapshot.epoch() > existing.epoch()
          || (snapshot.epoch() == existing.epoch() && snapshot.sequence() > existing.sequence())) {
        certifiedSnapshots.put(snapshot.laneKey(), snapshot);
      }
    } finally {
      lock.unlock();
    }
  }

  @Override
  public Optional<LaneStateSnapshot> findLatestCertifiedSnapshot(LaneKey laneKey) {
    return Optional.ofNullable(certifiedSnapshots.get(laneKey));
  }

  @Override
  public JournalCheckpoint getOrInitCheckpoint(LaneKey laneKey, long epoch, Instant now) {
    ReentrantLock lock = lockFor(laneKey);
    lock.lock();
    try {
      return checkpoints.computeIfAbsent(
          laneEpochKey(laneKey, epoch),
          k -> new JournalCheckpoint(laneKey, epoch, 0L, "GENESIS", false, null, now));
    } finally {
      lock.unlock();
    }
  }

  @Override
  public JournalApplyOutcome applyOrderedBatch(MutationBatch batch, Instant now) {
    if (!chainVerifier.isBatchIntegrityValid(batch)) {
      return JournalApplyOutcome.CORRUPT_BATCH;
    }
    ReentrantLock lock = lockFor(batch.laneKey());
    lock.lock();
    try {
      String key = laneEpochKey(batch.laneKey(), batch.epoch());
      JournalCheckpoint cp =
          checkpoints.computeIfAbsent(
              key,
              k ->
                  new JournalCheckpoint(
                      batch.laneKey(), batch.epoch(), 0L, "GENESIS", false, null, now));

      if (batch.toSeq() <= cp.lastAppliedSeq()) {
        return verifyAlreadyAppliedPayload(key, batch);
      }
      MutationBatch effectiveBatch = batch;
      if (batch.fromSeq() <= cp.lastAppliedSeq()) {
        if (cp.sealed()) {
          return JournalApplyOutcome.STALE_POST_SEAL_REJECTED;
        }
        effectiveBatch =
            chainVerifier.extractVerifiedUncommittedSuffix(
                batch,
                recordsByLaneEpochSeq.getOrDefault(key, Map.of()),
                cp.lastAppliedSeq(),
                cp.lastAppliedHash());
        if (effectiveBatch == null) {
          return JournalApplyOutcome.CONFLICTING_DUPLICATE;
        }
      } else {
        if (cp.sealed()) {
          return JournalApplyOutcome.STALE_POST_SEAL_REJECTED;
        }
        if (batch.fromSeq() != cp.lastAppliedSeq() + 1L) {
          return JournalApplyOutcome.GAP_DETECTED;
        }
        if (!cp.lastAppliedHash().equals(batch.priorHash())) {
          return JournalApplyOutcome.HASH_MISMATCH;
        }
      }

      Map<UUID, ReservationSnapshot> resUpdates = new LinkedHashMap<>();
      Map<String, ReservationSnapshot> opUpdates = new LinkedHashMap<>();
      List<OutboxEventRecord> outboxUpdates =
          InMemoryJournalEffectStager.stageEffects(
              effectiveBatch, codec, resUpdates, opUpdates, now);

      String preCommitFailure = failNextBeforeCommitReason.getAndSet(null);
      if (preCommitFailure != null) {
        throw new IllegalStateException(preCommitFailure);
      }

      journalByLaneEpoch.computeIfAbsent(key, k -> new ArrayList<>()).add(effectiveBatch);
      Map<Long, MutationRecord> seqMap =
          recordsByLaneEpochSeq.computeIfAbsent(key, k -> new ConcurrentHashMap<>());
      for (MutationRecord r : effectiveBatch.records()) {
        seqMap.put(r.sequence(), r);
      }
      checkpoints.put(
          key,
          new JournalCheckpoint(
              effectiveBatch.laneKey(),
              effectiveBatch.epoch(),
              effectiveBatch.toSeq(),
              effectiveBatch.endHash(),
              false,
              null,
              now));
      reservations.putAll(resUpdates);
      operations.putAll(opUpdates);
      for (OutboxEventRecord ev : outboxUpdates) {
        outboxById.putIfAbsent(ev.eventId(), ev);
      }
      transactionCount.incrementAndGet();
      totalAppliedRecords.addAndGet(effectiveBatch.records().size());

      String postCommitFailure = failNextAfterCommitReason.getAndSet(null);
      if (postCommitFailure != null) {
        throw new IllegalStateException(postCommitFailure);
      }
      return JournalApplyOutcome.APPLIED;
    } finally {
      lock.unlock();
    }
  }

  @Override
  public JournalCheckpoint applySeal(SealMarker seal, Instant now) {
    ReentrantLock lock = lockFor(seal.laneKey());
    lock.lock();
    try {
      String key = laneEpochKey(seal.laneKey(), seal.oldEpoch());
      JournalCheckpoint cp =
          checkpoints.computeIfAbsent(
              key,
              k ->
                  new JournalCheckpoint(
                      seal.laneKey(), seal.oldEpoch(), 0L, "GENESIS", false, null, now));
      if (cp.sealed()) {
        return cp;
      }
      JournalCheckpoint sealed =
          new JournalCheckpoint(
              cp.laneKey(),
              cp.epoch(),
              cp.lastAppliedSeq(),
              cp.lastAppliedHash(),
              true,
              cp.lastAppliedSeq(),
              now);
      checkpoints.put(key, sealed);
      return sealed;
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void stagePoisonMessage(PoisonRecord poison) {
    ReentrantLock lock = lockFor(poison.laneKey());
    lock.lock();
    try {
      poisonStaging.computeIfAbsent(poison.laneKey(), k -> new ArrayList<>()).add(poison);
    } finally {
      lock.unlock();
    }
  }

  @Override
  public List<PoisonRecord> listPoisonMessages(LaneKey laneKey) {
    ReentrantLock lock = lockFor(laneKey);
    lock.lock();
    try {
      return List.copyOf(poisonStaging.getOrDefault(laneKey, List.of()));
    } finally {
      lock.unlock();
    }
  }

  @Override
  public List<MutationBatch> listJournalBatches(LaneKey laneKey, long epoch) {
    ReentrantLock lock = lockFor(laneKey);
    lock.lock();
    try {
      return List.copyOf(journalByLaneEpoch.getOrDefault(laneEpochKey(laneKey, epoch), List.of()));
    } finally {
      lock.unlock();
    }
  }

  @Override
  public Optional<ReservationSnapshot> findJournaledReservation(UUID reservationId) {
    return Optional.ofNullable(reservations.get(reservationId));
  }

  @Override
  public Optional<ReservationSnapshot> findJournaledOperation(String operationId) {
    return Optional.ofNullable(operations.get(operationId));
  }

  @Override
  public List<ReservationSnapshot> enumeratePerformanceReservations(UUID performanceId) {
    return reservations.values().stream()
        .filter(r -> r.performanceId().equals(performanceId))
        .sorted(Comparator.comparing(ReservationSnapshot::acceptedAt))
        .toList();
  }

  @Override
  public List<OutboxEventRecord> listOutboxEvents() {
    return outboxById.values().stream()
        .sorted(
            Comparator.comparing(OutboxEventRecord::occurredAt)
                .thenComparingLong(OutboxEventRecord::sequence))
        .toList();
  }

  @Override
  public List<OutboxEventRecord> listUnpublishedOutboxEvents(int limit) {
    return outboxById.values().stream()
        .filter(
            ev ->
                !publishedOutboxIds.contains(ev.eventId())
                    && !poisonedOutboxIds.contains(ev.eventId()))
        .sorted(
            Comparator.comparing(OutboxEventRecord::occurredAt)
                .thenComparingLong(OutboxEventRecord::sequence))
        .limit(limit)
        .toList();
  }

  @Override
  public void markOutboxPublished(OutboxEventRecord record) {
    publishedOutboxIds.add(record.eventId());
    outboxLeases.remove(record.eventId());
  }

  @Override
  public boolean tryClaimOutboxItem(
      OutboxEventRecord record, String ownerInstanceId, Instant now, int leaseSeconds) {
    if (publishedOutboxIds.contains(record.eventId())
        || poisonedOutboxIds.contains(record.eventId())) {
      return false;
    }
    OutboxLease updated =
        outboxLeases.compute(
            record.eventId(),
            (id, existing) -> {
              if (existing == null
                  || existing.until().isBefore(now)
                  || existing.owner().equals(ownerInstanceId)) {
                return new OutboxLease(ownerInstanceId, now.plusSeconds(Math.max(5, leaseSeconds)));
              }
              return existing;
            });
    return updated != null && updated.owner().equals(ownerInstanceId);
  }

  @Override
  public int recordOutboxFailure(
      OutboxEventRecord record, String errorMessage, Instant now, int maxAttempts) {
    outboxLeases.remove(record.eventId());
    int attempts = outboxFailures.merge(record.eventId(), 1, Integer::sum);
    if (attempts >= Math.max(1, maxAttempts)) {
      poisonedOutboxIds.add(record.eventId());
    }
    return attempts;
  }

  public boolean isOutboxPoisoned(UUID eventId) {
    return poisonedOutboxIds.contains(eventId);
  }

  @Override
  public boolean isCommandGroupQuarantined(String groupKey) {
    return quarantinedCommandGroups.contains(groupKey);
  }

  @Override
  public int incrementCommandRetryCount(
      String messageId, String groupKey, String errorMessage, Instant now) {
    return commandRetryCounts.merge(messageId, 1, Integer::sum);
  }

  @Override
  public void clearCommandRetryCount(String messageId) {
    commandRetryCounts.remove(messageId);
  }

  @Override
  public void quarantineCommandGroup(
      String groupKey,
      String messageId,
      String commandType,
      String rawPayload,
      String reason,
      Instant now) {
    quarantinedCommandGroups.add(groupKey);
    quarantinedCommandPayloads
        .computeIfAbsent(groupKey, k -> new ArrayList<>())
        .add(messageId + ":" + commandType + ":" + reason);
  }

  public List<String> quarantinedCommandEntries(String groupKey) {
    return List.copyOf(quarantinedCommandPayloads.getOrDefault(groupKey, List.of()));
  }

  @Override
  public void saveTransfer(EscrowTransfer transfer) {
    transfers.put(transfer.transferId(), transfer);
  }

  @Override
  public Optional<EscrowTransfer> findTransfer(UUID transferId) {
    return Optional.ofNullable(transfers.get(transferId));
  }

  @Override
  public void savePerformanceCutoffs(PerformanceCutoffRecord cutoffs) {
    performanceCutoffs.put(cutoffs.performanceId(), cutoffs);
  }

  @Override
  public Optional<PerformanceCutoffRecord> findPerformanceCutoffs(UUID performanceId) {
    return Optional.ofNullable(performanceCutoffs.get(performanceId));
  }

  public void replaceJournalBatchesForTest(
      LaneKey laneKey, long epoch, List<MutationBatch> replacement) {
    ReentrantLock lock = lockFor(laneKey);
    lock.lock();
    try {
      String key = laneEpochKey(laneKey, epoch);
      journalByLaneEpoch.put(key, new ArrayList<>(replacement));
      Map<Long, MutationRecord> seqMap = new ConcurrentHashMap<>();
      for (MutationBatch b : replacement) {
        for (MutationRecord r : b.records()) {
          seqMap.put(r.sequence(), r);
        }
      }
      recordsByLaneEpochSeq.put(key, seqMap);
    } finally {
      lock.unlock();
    }
  }

  private JournalApplyOutcome verifyAlreadyAppliedPayload(String key, MutationBatch incoming) {
    Map<Long, MutationRecord> stored = recordsByLaneEpochSeq.getOrDefault(key, Map.of());
    for (MutationRecord rec : incoming.records()) {
      MutationRecord existing = stored.get(rec.sequence());
      if (existing == null
          || !existing.payloadHash().equals(rec.payloadHash())
          || !existing.endHash().equals(rec.endHash())
          || !existing.priorHash().equals(rec.priorHash())
          || existing.mutationType() != rec.mutationType()) {
        return JournalApplyOutcome.CONFLICTING_DUPLICATE;
      }
    }
    return JournalApplyOutcome.DUPLICATE;
  }

  private ReentrantLock lockFor(LaneKey laneKey) {
    return laneLocks.computeIfAbsent(laneKey, k -> new ReentrantLock());
  }

  private static String laneEpochKey(LaneKey key, long epoch) {
    return key.fifoGroupId() + ":e" + epoch;
  }
}
