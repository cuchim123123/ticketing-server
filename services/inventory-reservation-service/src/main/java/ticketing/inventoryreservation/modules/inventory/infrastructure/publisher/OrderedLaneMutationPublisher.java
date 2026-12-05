package ticketing.inventoryreservation.modules.inventory.infrastructure.publisher;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import ticketing.inventoryreservation.modules.inventory.application.models.DurablePublishOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxPublishRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.HashPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.MutationChainVerifier;

/**
 * Ownership-aware, bounded group-commit ordered outbox publisher (ADR-01).
 *
 * <p>Coalesces concurrent mutations on a lane into immutable SQS FIFO batches without blocking
 * independent lanes or holding a request-wide lock across Lua execution; advances {@code ackedSeq}
 * strictly over positively acknowledged contiguous prefixes after fresh ownership verification.
 */
public final class OrderedLaneMutationPublisher implements DurableMutationPublisherPort {
  public static final int DEFAULT_MAX_BATCH_SIZE = 24;
  public static final int DEFAULT_MAX_BATCH_BYTES = 180_000;
  public static final int DEFAULT_MAX_PENDING_PER_LANE = 256;
  public static final long DEFAULT_WAIT_TIMEOUT_MS = 2_000L;

  private final InventoryLaneEnginePort laneEngine;
  private final FifoHandoffQueuePort fifoQueue;
  private final LaneOwnershipPort ownership;
  private final ImmutableMutationBatchBuilder batchBuilder;
  private final Clock clock;
  private final int maxBatchSize;
  private final int maxPendingPerLane;
  private final long waitTimeoutMs;

  private final ConcurrentHashMap<LaneKey, LanePublisherState> laneStates =
      new ConcurrentHashMap<>();
  private final AtomicLong totalBatchesPublished = new AtomicLong();
  private final AtomicLong totalRecordsPublished = new AtomicLong();
  private final AtomicLong totalPublishFailures = new AtomicLong();
  private final AtomicLong totalSqsLatencyNanos = new AtomicLong();
  private final AtomicLong totalVerifyLatencyNanos = new AtomicLong();
  private final AtomicLong totalAckLuaLatencyNanos = new AtomicLong();

  private static final class LanePublisherState {
    final ReentrantLock publishLock = new ReentrantLock();
    final CopyOnWriteArrayList<PendingWaiter> waiters = new CopyOnWriteArrayList<>();
    final AtomicInteger activeWaiterCount = new AtomicInteger();
    final AtomicLong knownEpoch = new AtomicLong(0L);
    final AtomicLong knownAckedSeq = new AtomicLong(-1L);
    final AtomicLong highestTargetSeq = new AtomicLong(0L);
    volatile MutationBatch inflightBatch;
  }

  private record PendingWaiter(
      long epoch, long targetSeq, CompletableFuture<DurablePublishOutcome> future) {}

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
    this.waitTimeoutMs = Math.max(100L, waitTimeoutMs);
  }

  @Override
  public void checkBackpressure(LaneKey laneKey) {
    LanePublisherState state = laneStates.get(laneKey);
    int waiting = state == null ? 0 : state.activeWaiterCount.get();
    if (waiting >= maxPendingPerLane) {
      throw backpressureExceeded(laneKey, waiting, waiting);
    }
    long estimatedPending =
        state == null || state.knownAckedSeq.get() < 0L
            ? -1L
            : Math.max(0L, state.highestTargetSeq.get() - state.knownAckedSeq.get());
    if (estimatedPending >= maxPendingPerLane) {
      long actualPending = laneEngine.pendingOutboxCount(laneKey);
      if (actualPending >= maxPendingPerLane) {
        throw backpressureExceeded(laneKey, actualPending, waiting);
      }
      return;
    }
    if (estimatedPending < 0L || estimatedPending >= Math.max(1, maxPendingPerLane / 2)) {
      long actualPending = laneEngine.pendingOutboxCount(laneKey);
      if (actualPending >= maxPendingPerLane) {
        throw backpressureExceeded(laneKey, actualPending, waiting);
      }
    }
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

    CompletableFuture<DurablePublishOutcome> future = new CompletableFuture<>();
    PendingWaiter waiter = new PendingWaiter(epoch, targetSequence, future);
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
      failWaiters(state, 0L, 0L, "Lane reset");
    }
  }

  public long totalBatchesPublished() {
    return totalBatchesPublished.get();
  }

  public long totalRecordsPublished() {
    return totalRecordsPublished.get();
  }

  public long totalPublishFailures() {
    return totalPublishFailures.get();
  }

  public double averageBatchSize() {
    long batches = totalBatchesPublished.get();
    return batches == 0 ? 0.0 : (double) totalRecordsPublished.get() / batches;
  }

  public double averageSqsAckMillis() {
    long batches = totalBatchesPublished.get();
    return batches == 0 ? 0.0 : (totalSqsLatencyNanos.get() / 1_000_000.0) / batches;
  }

  public double averageVerifyMillis() {
    long batches = totalBatchesPublished.get();
    return batches == 0 ? 0.0 : (totalVerifyLatencyNanos.get() / 1_000_000.0) / batches;
  }

  public double averageAckLuaMillis() {
    long batches = totalBatchesPublished.get();
    return batches == 0 ? 0.0 : (totalAckLuaLatencyNanos.get() / 1_000_000.0) / batches;
  }

  private void drainUntilCoveredOrBlocked(
      LaneKey laneKey, LaneLease expectedLease, long targetSeq, LanePublisherState state) {
    long epoch = expectedLease.epoch();
    long ackedSeq = ensureKnownAckedSeq(laneKey, epoch, state);
    if (ackedSeq >= targetSeq) {
      completeCoveredWaiters(state, epoch, ackedSeq);
      return;
    }
    while (ackedSeq < targetSeq) {
      int step = publishNextContiguousBatch(laneKey, expectedLease, state);
      if (step < 0) {
        failWaiters(
            state,
            epoch,
            Math.max(0L, state.knownAckedSeq.get()),
            "Ordered prefix publish unacknowledged");
        return;
      }
      if (step == 0) {
        ackedSeq = refreshAckedSeq(laneKey, epoch, state);
        if (ackedSeq >= targetSeq) {
          completeCoveredWaiters(state, epoch, ackedSeq);
        } else {
          failWaiters(
              state, epoch, ackedSeq, "Outbox record missing before targetSeq=" + targetSeq);
        }
        return;
      }
      ackedSeq = state.knownAckedSeq.get();
      completeCoveredWaiters(state, epoch, ackedSeq);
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
      totalPublishFailures.incrementAndGet();
      return -1;
    }

    Instant afterSend = clock.instant();
    long verifyStart = System.nanoTime();
    boolean stillOwned = ownership.verifyOwnedAndValid(laneKey, epoch, afterSend);
    long verifyNanos = System.nanoTime() - verifyStart;
    if (!stillOwned) {
      totalPublishFailures.incrementAndGet();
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
      totalPublishFailures.incrementAndGet();
      return -1;
    }

    state.inflightBatch = null;
    state.knownEpoch.set(epoch);
    state.knownAckedSeq.set(batch.toSeq());
    totalBatchesPublished.incrementAndGet();
    totalRecordsPublished.addAndGet(batch.records().size());
    totalSqsLatencyNanos.addAndGet(sendNanos);
    totalVerifyLatencyNanos.addAndGet(verifyNanos);
    totalAckLuaLatencyNanos.addAndGet(ackNanos);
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

  private void completeCoveredWaiters(LanePublisherState state, long epoch, long ackedSeq) {
    for (PendingWaiter w : state.waiters) {
      if (w.epoch() == epoch && w.targetSeq() <= ackedSeq) {
        w.future().complete(DurablePublishOutcome.acked(epoch, ackedSeq));
      }
    }
  }

  private void failWaiters(
      LanePublisherState state, long epoch, long ackedSeq, String failureReason) {
    for (PendingWaiter w : state.waiters) {
      if (epoch == 0L || w.epoch() == epoch) {
        w.future()
            .complete(DurablePublishOutcome.unacknowledged(w.epoch(), ackedSeq, failureReason));
      }
    }
  }

  private long safeReadAcked(LaneKey laneKey, long epoch) {
    try {
      return laneEngine.readAckedSequence(laneKey, epoch);
    } catch (RuntimeException ex) {
      return 0L;
    }
  }
}
