package ticketing.inventoryreservation.modules.inventory.infrastructure.publisher;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import ticketing.inventoryreservation.modules.inventory.application.models.DurablePublishOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxPublishRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.MutationChainVerifier;

/** Ownership-aware, bounded group-commit ordered outbox publisher (ADR-01). */
public final class OrderedLaneMutationPublisher implements DurableMutationPublisherPort {
  public static final int DEFAULT_MAX_BATCH_SIZE = 24;
  public static final int DEFAULT_MAX_BATCH_BYTES = 180_000;
  public static final int DEFAULT_MAX_PENDING_PER_LANE = 256;
  public static final int DEFAULT_MAX_JOURNAL_LAG_PER_LANE = 512;
  public static final long DEFAULT_WAIT_TIMEOUT_MS = 2_000L;
  private static final long MIN_LAG_REFRESH_MILLIS = 50L;

  private final InventoryLaneEnginePort laneEngine;
  private final FifoHandoffQueuePort fifoQueue;
  private final LaneOwnershipPort ownership;
  private final ImmutableMutationBatchBuilder batchBuilder;
  private final Clock clock;
  private final int maxBatchSize;
  private final int maxPendingPerLane;
  private final int maxJournalLagPerLane;
  private final long waitTimeoutMs;
  private volatile InventoryJournalStorePort journalStore;

  private final ConcurrentHashMap<LaneKey, LanePublisherState> laneStates =
      new ConcurrentHashMap<>();
  private final PublisherMetrics metrics = new PublisherMetrics();

  public OrderedLaneMutationPublisher(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      LaneOwnershipPort ownership,
      HashPort hashPort,
      Clock clock) {
    this(
        laneEngine,
        fifoQueue,
        ownership,
        hashPort,
        clock,
        DEFAULT_MAX_BATCH_SIZE,
        DEFAULT_MAX_BATCH_BYTES,
        DEFAULT_MAX_PENDING_PER_LANE,
        DEFAULT_MAX_JOURNAL_LAG_PER_LANE,
        DEFAULT_WAIT_TIMEOUT_MS);
  }

  public OrderedLaneMutationPublisher(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      LaneOwnershipPort ownership,
      HashPort hashPort,
      Clock clock,
      int maxBatchSize,
      int maxBatchBytes,
      int maxPendingPerLane,
      long waitTimeoutMs) {
    this(
        laneEngine,
        fifoQueue,
        ownership,
        hashPort,
        clock,
        maxBatchSize,
        maxBatchBytes,
        maxPendingPerLane,
        DEFAULT_MAX_JOURNAL_LAG_PER_LANE,
        waitTimeoutMs);
  }

  public OrderedLaneMutationPublisher(
      InventoryLaneEnginePort laneEngine,
      FifoHandoffQueuePort fifoQueue,
      LaneOwnershipPort ownership,
      HashPort hashPort,
      Clock clock,
      int maxBatchSize,
      int maxBatchBytes,
      int maxPendingPerLane,
      int maxJournalLagPerLane,
      long waitTimeoutMs) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.fifoQueue = Objects.requireNonNull(fifoQueue, "fifoQueue required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.batchBuilder =
        new ImmutableMutationBatchBuilder(
            new MutationChainVerifier(Objects.requireNonNull(hashPort, "hashPort required")),
            maxBatchBytes);
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.maxBatchSize = Math.max(1, Math.min(maxBatchSize, 32));
    this.maxPendingPerLane = Math.max(1, maxPendingPerLane);
    this.maxJournalLagPerLane = Math.max(1, maxJournalLagPerLane);
    this.waitTimeoutMs = Math.max(100L, waitTimeoutMs);
  }

  public void attachJournalStore(InventoryJournalStorePort journalStore) {
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
  }

  @Override
  public void checkBackpressure(LaneKey laneKey) {
    LanePublisherState state = laneStates.get(laneKey);
    int waiting = state == null ? 0 : state.activeWaiterCount.get();
    if (waiting >= maxPendingPerLane) {
      throw backpressureExceeded(laneKey, waiting, waiting);
    }
    if (state != null) {
      long lag = state.journalLag();
      if (lag >= maxJournalLagPerLane) {
        lag =
            state.refreshDurableLag(laneKey, journalStore, clock.instant(), MIN_LAG_REFRESH_MILLIS);
      }
      if (lag >= maxJournalLagPerLane) {
        throw new InventoryDomainException(
            InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
            "Journal lag backpressure saturated on "
                + laneKey.fifoGroupId()
                + " (lag="
                + lag
                + "/"
                + maxJournalLagPerLane
                + ")");
      }
    }
    long estimatedPending = state == null ? -1L : state.estimatedPendingOutbox();
    if (estimatedPending < 0L || estimatedPending >= Math.max(1, maxPendingPerLane / 2)) {
      long actualPending = laneEngine.pendingOutboxCount(laneKey);
      if (actualPending >= maxPendingPerLane) {
        throw backpressureExceeded(laneKey, actualPending, waiting);
      }
    }
  }

  @Override
  public void onJournalApplied(LaneKey laneKey, long epoch, long appliedSeq) {
    laneStates
        .computeIfAbsent(laneKey, k -> new LanePublisherState())
        .recordJournalApplied(epoch, appliedSeq);
  }

  public long maxObservedJournalLag() {
    return laneStates.values().stream().mapToLong(LanePublisherState::journalLag).max().orElse(0L);
  }

  public long totalEstimatedPendingOutbox() {
    return laneStates.values().stream()
        .mapToLong(s -> Math.max(0L, s.estimatedPendingOutbox()))
        .sum();
  }

  public double oldestPendingAgeSeconds() {
    long nowMs = clock.instant().toEpochMilli();
    return laneStates.values().stream()
        .mapToDouble(s -> s.oldestPendingAgeSeconds(nowMs))
        .max()
        .orElse(0.0);
  }

  @Override
  public DurablePublishOutcome awaitDurablePrefix(
      LaneKey laneKey, LaneLease expectedLease, long targetSequence, Instant now) {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(expectedLease, "expectedLease required");
    long epoch = expectedLease.epoch();
    LanePublisherState state = laneStates.computeIfAbsent(laneKey, k -> new LanePublisherState());
    if (state.knownEpoch.get() == epoch && state.knownAckedSeq.get() >= targetSequence) {
      return DurablePublishOutcome.acked(epoch, state.knownAckedSeq.get());
    }
    state.highestTargetSeq.accumulateAndGet(targetSequence, Math::max);
    state.recordPendingObserved(now.toEpochMilli());

    CompletableFuture<DurablePublishOutcome> future = new CompletableFuture<>();
    LanePublisherState.PendingWaiter waiter =
        new LanePublisherState.PendingWaiter(epoch, targetSequence, future);
    state.waiters.add(waiter);
    state.activeWaiterCount.incrementAndGet();

    long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitTimeoutMs);
    try {
      while (true) {
        if (future.isDone()) {
          return future.getNow(
              DurablePublishOutcome.unacknowledged(
                  epoch, safeReadAcked(laneKey, epoch), "Future completed without outcome"));
        }
        if (state.publishLock.tryLock()) {
          try {
            drainUntilCoveredOrBlocked(laneKey, expectedLease, targetSequence, state);
          } finally {
            state.publishLock.unlock();
          }
          if (future.isDone()) {
            return future.getNow(
                DurablePublishOutcome.unacknowledged(
                    epoch, safeReadAcked(laneKey, epoch), "Leader completed without outcome"));
          }
          return DurablePublishOutcome.unacknowledged(
              epoch, safeReadAcked(laneKey, epoch), "Ordered prefix publish not yet acknowledged");
        }
        long remainingMs =
            Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
        if (System.nanoTime() >= deadlineNanos) {
          return DurablePublishOutcome.unacknowledged(
              epoch, safeReadAcked(laneKey, epoch), "Timed out waiting for ordered publisher");
        }
        try {
          return future.get(Math.min(5L, remainingMs), TimeUnit.MILLISECONDS);
        } catch (TimeoutException ex) {
          continue;
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          return DurablePublishOutcome.unacknowledged(
              epoch, safeReadAcked(laneKey, epoch), "Interrupted awaiting durable ACK");
        } catch (ExecutionException ex) {
          return DurablePublishOutcome.unacknowledged(
              epoch, safeReadAcked(laneKey, epoch), "Publisher failure: " + ex.getMessage());
        }
      }
    } finally {
      state.waiters.remove(waiter);
      state.activeWaiterCount.decrementAndGet();
    }
  }

  @Override
  public int flushPending(LaneKey laneKey, LaneLease expectedLease, Instant now) {
    LanePublisherState state = laneStates.computeIfAbsent(laneKey, k -> new LanePublisherState());
    if (!state.publishLock.tryLock()) {
      return 0;
    }
    try {
      int totalPublished = 0;
      for (int round = 0; round < 32; round++) {
        int published = publishNextContiguousBatch(laneKey, expectedLease, state);
        if (published <= 0) {
          break;
        }
        totalPublished += published;
      }
      return totalPublished;
    } finally {
      state.publishLock.unlock();
    }
  }

  @Override
  public void resetLane(LaneKey laneKey) {
    LanePublisherState state = laneStates.remove(laneKey);
    if (state != null) {
      state.inflightBatch = null;
      state.failWaiters(0L, 0L, "Lane reset");
    }
  }

  public long totalBatchesPublished() {
    return metrics.totalBatchesPublished();
  }

  public long totalRecordsPublished() {
    return metrics.totalRecordsPublished();
  }

  public long totalPublishFailures() {
    return metrics.totalPublishFailures();
  }

  public double averageBatchSize() {
    return metrics.averageBatchSize();
  }

  public double averageSqsAckMillis() {
    return metrics.averageSqsAckMillis();
  }

  public double averageVerifyMillis() {
    return metrics.averageVerifyMillis();
  }

  public double averageAckLuaMillis() {
    return metrics.averageAckLuaMillis();
  }

  private void drainUntilCoveredOrBlocked(
      LaneKey laneKey, LaneLease expectedLease, long targetSeq, LanePublisherState state) {
    long epoch = expectedLease.epoch();
    long ackedSeq = ensureKnownAckedSeq(laneKey, epoch, state);
    if (ackedSeq >= targetSeq) {
      state.completeCoveredWaiters(epoch, ackedSeq);
      return;
    }
    while (ackedSeq < targetSeq) {
      int step = publishNextContiguousBatch(laneKey, expectedLease, state);
      if (step < 0) {
        state.failWaiters(
            epoch,
            Math.max(0L, state.knownAckedSeq.get()),
            "Ordered prefix publish unacknowledged");
        return;
      }
      if (step == 0) {
        ackedSeq = refreshAckedSeq(laneKey, epoch, state);
        if (ackedSeq >= targetSeq) {
          state.completeCoveredWaiters(epoch, ackedSeq);
        } else {
          state.failWaiters(epoch, ackedSeq, "Outbox record missing before targetSeq=" + targetSeq);
        }
        return;
      }
      ackedSeq = state.knownAckedSeq.get();
      state.completeCoveredWaiters(epoch, ackedSeq);
    }
  }

  private int publishNextContiguousBatch(
      LaneKey laneKey, LaneLease expectedLease, LanePublisherState state) {
    long epoch = expectedLease.epoch();
    Instant beforeSend = clock.instant();
    if (!expectedLease.isOwnedAndValidAt(
        ownership.ownerInstanceId(), beforeSend, ownership.clockSkewMargin())) {
      if (!ownership.verifyOwnedAndValid(laneKey, epoch, beforeSend)) {
        return -1;
      }
    }

    long ackedSeq = ensureKnownAckedSeq(laneKey, epoch, state);
    MutationBatch batch = state.inflightBatch;
    if (batch != null
        && (batch.epoch() != epoch
            || batch.toSeq() <= ackedSeq
            || batch.fromSeq() != ackedSeq + 1L)) {
      state.inflightBatch = null;
      batch = null;
    }

    if (batch == null) {
      List<OutboxPublishRecord> pending =
          laneEngine.readPendingOutboxRange(laneKey, epoch, ackedSeq + 1L, maxBatchSize);
      if (pending.isEmpty()) {
        return 0;
      }
      batch =
          batchBuilder.buildContiguousBatch(
              laneKey, epoch, expectedLease.ownerInstanceId(), ackedSeq + 1L, pending);
      if (batch == null) {
        return 0;
      }
      state.inflightBatch = batch;
    }

    long sendStart = System.nanoTime();
    boolean sqsAcked = fifoQueue.sendMutationBatch(batch, beforeSend);
    long sendNanos = System.nanoTime() - sendStart;
    if (!sqsAcked) {
      metrics.recordFailure();
      return -1;
    }

    Instant afterSend = clock.instant();
    long verifyStart = System.nanoTime();
    boolean stillOwned = ownership.verifyOwnedAndValid(laneKey, epoch, afterSend);
    long verifyNanos = System.nanoTime() - verifyStart;
    if (!stillOwned) {
      metrics.recordFailure();
      return -1;
    }

    long ackStart = System.nanoTime();
    boolean prefixAcked =
        laneEngine.acknowledgeOutboxPrefix(
            laneKey,
            epoch,
            expectedLease.ownerInstanceId(),
            batch.fromSeq(),
            batch.toSeq(),
            afterSend);
    long ackNanos = System.nanoTime() - ackStart;
    if (!prefixAcked) {
      state.knownAckedSeq.set(-1L);
      metrics.recordFailure();
      return -1;
    }

    state.inflightBatch = null;
    state.knownEpoch.set(epoch);
    state.knownAckedSeq.set(batch.toSeq());
    state.clearPendingIfCaughtUp();
    metrics.recordSuccess(batch.records().size(), sendNanos, verifyNanos, ackNanos);
    return batch.records().size();
  }

  private long ensureKnownAckedSeq(LaneKey laneKey, long epoch, LanePublisherState state) {
    if (state.knownEpoch.get() == epoch && state.knownAckedSeq.get() >= 0L) {
      return state.knownAckedSeq.get();
    }
    return refreshAckedSeq(laneKey, epoch, state);
  }

  private long refreshAckedSeq(LaneKey laneKey, long epoch, LanePublisherState state) {
    long acked = laneEngine.readAckedSequence(laneKey, epoch);
    state.knownEpoch.set(epoch);
    state.knownAckedSeq.set(acked);
    return acked;
  }

  private static InventoryDomainException backpressureExceeded(
      LaneKey laneKey, long pendingOutbox, int waiting) {
    return new InventoryDomainException(
        InventoryErrorCode.LANE_FRAGMENTED_OR_UNAVAILABLE,
        "Lane outbox backpressure saturated on "
            + laneKey.fifoGroupId()
            + " (pendingOutbox="
            + pendingOutbox
            + ", waiting="
            + waiting
            + ")");
  }

  private long safeReadAcked(LaneKey laneKey, long epoch) {
    try {
      return laneEngine.readAckedSequence(laneKey, epoch);
    } catch (RuntimeException ex) {
      return 0L;
    }
  }
}
