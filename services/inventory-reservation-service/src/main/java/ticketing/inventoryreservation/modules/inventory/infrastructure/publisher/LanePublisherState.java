package ticketing.inventoryreservation.modules.inventory.infrastructure.publisher;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import ticketing.inventoryreservation.modules.inventory.application.models.DurablePublishOutcome;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;

/** Per-lane mutable publisher coordination state (package-private). */
final class LanePublisherState {
  final ReentrantLock publishLock = new ReentrantLock();
  final CopyOnWriteArrayList<PendingWaiter> waiters = new CopyOnWriteArrayList<>();
  final AtomicInteger activeWaiterCount = new AtomicInteger();
  final AtomicLong knownEpoch = new AtomicLong(0L);
  final AtomicLong knownAckedSeq = new AtomicLong(-1L);
  final AtomicLong highestTargetSeq = new AtomicLong(0L);
  final AtomicLong oldestPendingSinceEpochMillis = new AtomicLong(0L);
  final AtomicLong observedJournalEpoch = new AtomicLong(0L);
  final AtomicLong observedJournalAppliedSeq = new AtomicLong(0L);
  final AtomicLong lastDurableRefreshMillis = new AtomicLong(0L);
  volatile MutationBatch inflightBatch;

  boolean tryClaimLagRefresh(long nowMillis, long minIntervalMillis) {
    long prev = lastDurableRefreshMillis.get();
    if (prev != 0L && (nowMillis - prev) < minIntervalMillis) {
      return false;
    }
    return lastDurableRefreshMillis.compareAndSet(prev, nowMillis);
  }

  long refreshDurableLag(
      LaneKey laneKey, InventoryJournalStorePort store, Instant now, long minIntervalMillis) {
    long epoch = knownEpoch.get();
    if (store == null || epoch <= 0L) {
      return journalLag();
    }
    if (tryClaimLagRefresh(now.toEpochMilli(), minIntervalMillis)) {
      try {
        JournalCheckpoint cp = store.getOrInitCheckpoint(laneKey, epoch, now);
        recordJournalApplied(cp.epoch(), cp.lastAppliedSeq());
      } catch (RuntimeException ex) {
        return journalLag();
      }
    }
    return journalLag();
  }

  void recordJournalApplied(long epoch, long appliedSeq) {
    long prevEpoch = observedJournalEpoch.get();
    if (epoch > prevEpoch) {
      observedJournalEpoch.set(epoch);
      observedJournalAppliedSeq.set(appliedSeq);
    } else if (epoch == prevEpoch) {
      observedJournalAppliedSeq.accumulateAndGet(appliedSeq, Math::max);
    }
  }

  long journalLag() {
    long acked = knownAckedSeq.get();
    long epoch = knownEpoch.get();
    if (acked <= 0L || epoch <= 0L) {
      return 0L;
    }
    long applied = observedJournalEpoch.get() == epoch ? observedJournalAppliedSeq.get() : 0L;
    return Math.max(0L, acked - applied);
  }

  long estimatedPendingOutbox() {
    long acked = knownAckedSeq.get();
    return acked < 0L ? -1L : Math.max(0L, highestTargetSeq.get() - acked);
  }

  void recordPendingObserved(long nowEpochMillis) {
    oldestPendingSinceEpochMillis.compareAndSet(0L, nowEpochMillis);
  }

  void clearPendingIfCaughtUp() {
    if (estimatedPendingOutbox() <= 0L) {
      oldestPendingSinceEpochMillis.set(0L);
    }
  }

  double oldestPendingAgeSeconds(long nowEpochMillis) {
    if (estimatedPendingOutbox() <= 0L) {
      return 0.0;
    }
    long since = oldestPendingSinceEpochMillis.get();
    return since <= 0L ? 0.0 : Math.max(0.0, (nowEpochMillis - since) / 1000.0);
  }

  void completeCoveredWaiters(long epoch, long ackedSeq) {
    for (PendingWaiter w : waiters) {
      if (w.epoch() == epoch && w.targetSeq() <= ackedSeq) {
        w.future().complete(DurablePublishOutcome.acked(epoch, ackedSeq));
      }
    }
  }

  void failWaiters(long epoch, long ackedSeq, String failureReason) {
    for (PendingWaiter w : waiters) {
      if (epoch == 0L || w.epoch() == epoch) {
        w.future()
            .complete(DurablePublishOutcome.unacknowledged(w.epoch(), ackedSeq, failureReason));
      }
    }
  }

  record PendingWaiter(
      long epoch, long targetSeq, CompletableFuture<DurablePublishOutcome> future) {}
}
