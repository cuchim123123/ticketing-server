package ticketing.inventoryreservation.modules.inventory.infrastructure.sqs;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import ticketing.inventoryreservation.modules.inventory.application.models.HandoffEnvelope;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * In-memory SQS FIFO faithful behavioral adapter for {@code @Profile("test")} execution and fault
 * injection. Preserves per-MessageGroupId FIFO ordering ({@code performanceId:laneId} across all
 * epochs) with NO automatic DLQ removal.
 */
public final class InMemoryFifoHandoffQueue implements FifoHandoffQueuePort {
  private final Map<String, Deque<HandoffEnvelope>> groupQueues = new ConcurrentHashMap<>();
  private final Map<String, HandoffEnvelope> inFlight = new ConcurrentHashMap<>();
  private final Set<String> dedupeIds = ConcurrentHashMap.newKeySet();
  private final ReentrantLock receiveLock = new ReentrantLock();

  private final AtomicBoolean failNextSendBeforeEnqueue = new AtomicBoolean(false);
  private final AtomicBoolean loseNextAckAfterEnqueue = new AtomicBoolean(false);
  private final AtomicBoolean duplicateNextDelivery = new AtomicBoolean(false);
  private final AtomicReference<Runnable> beforeSendHook = new AtomicReference<>();
  private final AtomicLong totalSendCalls = new AtomicLong();

  public void injectFailNextSendBeforeEnqueue() {
    failNextSendBeforeEnqueue.set(true);
  }

  public void injectLoseNextAckAfterEnqueue() {
    loseNextAckAfterEnqueue.set(true);
  }

  public void injectDuplicateNextDelivery() {
    duplicateNextDelivery.set(true);
  }

  public void setBeforeSendHook(Runnable hook) {
    beforeSendHook.set(hook);
  }

  /** Simulates SQS FIFO 5-minute deduplication window expiry for redelivery tests. */
  public void clearDedupeWindow() {
    dedupeIds.clear();
  }

  /** Simulates visibility-timeout expiry returning unacknowledged messages to the head of FIFO. */
  public void requeueUnacknowledged() {
    receiveLock.lock();
    try {
      List<HandoffEnvelope> pending = new ArrayList<>(inFlight.values());
      inFlight.clear();
      for (int i = pending.size() - 1; i >= 0; i--) {
        HandoffEnvelope env = pending.get(i);
        groupQueues
            .computeIfAbsent(env.fifoGroupId(), k -> new ConcurrentLinkedDeque<>())
            .addFirst(env);
      }
    } finally {
      receiveLock.unlock();
    }
  }

  @Override
  public boolean sendMutationBatch(MutationBatch batch, Instant now) {
    totalSendCalls.incrementAndGet();
    Runnable hook = beforeSendHook.get();
    if (hook != null) {
      hook.run();
    }
    if (failNextSendBeforeEnqueue.compareAndSet(true, false)) {
      return false;
    }
    String groupId = batch.laneKey().fifoGroupId();
    String dedupeId = batch.batchId().toString();
    if (dedupeIds.add(dedupeId)) {
      HandoffEnvelope env =
          new HandoffEnvelope(
              UUID.randomUUID().toString(),
              UUID.randomUUID().toString(),
              groupId,
              dedupeId,
              batch,
              null,
              now);
      groupQueues.computeIfAbsent(groupId, k -> new ConcurrentLinkedDeque<>()).addLast(env);
      if (duplicateNextDelivery.compareAndSet(true, false)) {
        HandoffEnvelope dup =
            new HandoffEnvelope(
                UUID.randomUUID().toString(),
                UUID.randomUUID().toString(),
                groupId,
                dedupeId + ":dup",
                batch,
                null,
                now);
        groupQueues.get(groupId).addLast(dup);
      }
    }
    return !loseNextAckAfterEnqueue.compareAndSet(true, false);
  }

  @Override
  public boolean sendSeal(SealMarker seal, Instant now) {
    String groupId = seal.laneKey().fifoGroupId();
    String dedupeId = "SEAL:" + seal.sealId();
    if (dedupeIds.add(dedupeId)) {
      HandoffEnvelope env =
          new HandoffEnvelope(
              UUID.randomUUID().toString(),
              UUID.randomUUID().toString(),
              groupId,
              dedupeId,
              null,
              seal,
              now);
      groupQueues.computeIfAbsent(groupId, k -> new ConcurrentLinkedDeque<>()).addLast(env);
    }
    return true;
  }

  /** Injects a raw out-of-order, conflicting, or stale batch directly into the FIFO group. */
  public void injectRawBatch(MutationBatch batch, Instant now) {
    String groupId = batch.laneKey().fifoGroupId();
    HandoffEnvelope env =
        new HandoffEnvelope(
            UUID.randomUUID().toString(),
            UUID.randomUUID().toString(),
            groupId,
            "RAW:" + UUID.randomUUID(),
            batch,
            null,
            now);
    groupQueues.computeIfAbsent(groupId, k -> new ConcurrentLinkedDeque<>()).addLast(env);
  }

  /** Injects a malformed/corrupt SQS message directly into the FIFO group. */
  public void injectMalformedMessage(
      LaneKey laneKey, String rawPayload, String parseError, Instant now) {
    String groupId = laneKey.fifoGroupId();
    HandoffEnvelope env =
        HandoffEnvelope.malformed(
            UUID.randomUUID().toString(),
            UUID.randomUUID().toString(),
            groupId,
            "MALFORMED:" + UUID.randomUUID(),
            rawPayload,
            parseError,
            now);
    groupQueues.computeIfAbsent(groupId, k -> new ConcurrentLinkedDeque<>()).addLast(env);
  }

  @Override
  public List<HandoffEnvelope> receive(int maxMessages) {
    receiveLock.lock();
    try {
      List<HandoffEnvelope> result = new ArrayList<>();
      Map<String, Deque<HandoffEnvelope>> snapshot = new LinkedHashMap<>(groupQueues);
      for (Deque<HandoffEnvelope> q : snapshot.values()) {
        while (result.size() < maxMessages) {
          HandoffEnvelope next = q.pollFirst();
          if (next == null) {
            break;
          }
          inFlight.put(next.receiptHandle(), next);
          result.add(next);
        }
        if (result.size() >= maxMessages) {
          break;
        }
      }
      return result;
    } finally {
      receiveLock.unlock();
    }
  }

  @Override
  public void deleteMessage(String receiptHandle) {
    inFlight.remove(receiptHandle);
  }

  public int pendingDepth() {
    return groupQueues.values().stream().mapToInt(Deque::size).sum();
  }

  public int inFlightCount() {
    return inFlight.size();
  }

  public long totalSendCalls() {
    return totalSendCalls.get();
  }
}
