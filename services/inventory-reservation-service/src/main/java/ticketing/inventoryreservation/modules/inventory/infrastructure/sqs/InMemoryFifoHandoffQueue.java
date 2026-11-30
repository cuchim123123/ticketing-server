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
import ticketing.inventoryreservation.modules.inventory.application.models.HandoffEnvelope;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * In-memory SQS FIFO faithful behavioral adapter for local/test execution and ADR-01 fault
 * injection. Preserves per-MessageGroupId FIFO ordering (groupId = performanceId:laneId across all
 * epochs) with NO automatic DLQ removal.
 */
public final class InMemoryFifoHandoffQueue implements FifoHandoffQueuePort {
  private final Map<String, Deque<HandoffEnvelope>> groupQueues = new ConcurrentHashMap<>();
  private final Map<String, HandoffEnvelope> inFlight = new ConcurrentHashMap<>();
  private final Set<String> dedupeIds = ConcurrentHashMap.newKeySet();

  private final AtomicBoolean failNextSendBeforeEnqueue = new AtomicBoolean(false);
  private final AtomicBoolean loseNextAckAfterEnqueue = new AtomicBoolean(false);
  private final AtomicBoolean duplicateNextDelivery = new AtomicBoolean(false);

  public void injectFailNextSendBeforeEnqueue() {
    failNextSendBeforeEnqueue.set(true);
  }

  public void injectLoseNextAckAfterEnqueue() {
    loseNextAckAfterEnqueue.set(true);
  }

  public void injectDuplicateNextDelivery() {
    duplicateNextDelivery.set(true);
  }

  @Override
  public boolean sendMutationBatch(MutationBatch batch, Instant now) {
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

  /**
   * Injects a raw out-of-order or stale batch directly into the FIFO group (for fault-injection
   * tests).
   */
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

  @Override
  public synchronized List<HandoffEnvelope> receive(int maxMessages) {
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
  }

  @Override
  public void deleteMessage(String receiptHandle) {
    inFlight.remove(receiptHandle);
  }

  public int pendingDepth() {
    return groupQueues.values().stream().mapToInt(Deque::size).sum();
  }
}
