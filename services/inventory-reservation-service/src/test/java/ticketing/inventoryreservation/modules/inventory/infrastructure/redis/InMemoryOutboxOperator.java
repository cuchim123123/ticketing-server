package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxPublishRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationStatus;

/**
 * Per-lane outbox range reader and atomic contiguous-prefix acknowledgement simulator matching
 * {@code ack_outbox_prefix.lua} semantics.
 */
final class InMemoryOutboxOperator {
  private InMemoryOutboxOperator() {}

  static List<OutboxPublishRecord> readPendingRange(
      InMemoryLaneSlot slot, long expectedEpoch, long fromSeq, int maxCount) {
    slot.lock.lock();
    try {
      if (slot.epoch != expectedEpoch) {
        return List.of();
      }
      List<OutboxPublishRecord> result = new ArrayList<>();
      for (long s = fromSeq; s < fromSeq + maxCount; s++) {
        OutboxPublishRecord rec = slot.outbox.get(s);
        if (rec == null) {
          break;
        }
        result.add(rec);
      }
      return result;
    } finally {
      slot.lock.unlock();
    }
  }

  static boolean acknowledgePrefix(
      InMemoryLaneSlot slot,
      long expectedEpoch,
      String expectedOwnerInstanceId,
      long fromSeq,
      long toSeq,
      Map<String, ReservationSnapshot> globalOperations) {
    slot.lock.lock();
    try {
      if (slot.state != LaneLifecycleState.ACTIVE
          || slot.epoch != expectedEpoch
          || !slot.ownerInstanceId.equals(expectedOwnerInstanceId)) {
        return false;
      }
      if (toSeq <= slot.ackedSequence) {
        return true;
      }
      if (fromSeq != slot.ackedSequence + 1L || toSeq > slot.sequence) {
        return false;
      }
      for (long s = fromSeq; s <= toSeq; s++) {
        slot.outbox.remove(s);
        UUID resId = slot.seqToReservationId.remove(s);
        if (resId != null) {
          ReservationSnapshot cur = slot.reservations.get(resId);
          if (cur != null && cur.status() == ReservationStatus.PROVISIONAL) {
            ReservationSnapshot held = InMemoryLaneSlot.withStatus(cur, ReservationStatus.HELD);
            slot.reservations.put(resId, held);
            globalOperations.put(held.operationId(), held);
          }
        }
      }
      slot.ackedSequence = toSeq;
      return true;
    } finally {
      slot.lock.unlock();
    }
  }

  static void fenceLane(InMemoryLaneSlot slot, long expectedEpoch) {
    slot.lock.lock();
    try {
      if (slot.epoch == expectedEpoch && slot.state != LaneLifecycleState.CANCELLED) {
        slot.state = LaneLifecycleState.FENCING;
      }
    } finally {
      slot.lock.unlock();
    }
  }

  static void cancelLane(InMemoryLaneSlot slot, long expectedEpoch) {
    slot.lock.lock();
    try {
      if (slot.epoch == expectedEpoch) {
        slot.state = LaneLifecycleState.CANCELLED;
        for (var entry : java.util.List.copyOf(slot.offerPolicies.entrySet())) {
          slot.offerPolicies.put(entry.getKey(), entry.getValue().deactivated());
        }
      }
    } finally {
      slot.lock.unlock();
    }
  }

  static long readAckedSequence(InMemoryLaneSlot slot, long expectedEpoch) {
    slot.lock.lock();
    try {
      return slot.epoch == expectedEpoch ? slot.ackedSequence : 0L;
    } finally {
      slot.lock.unlock();
    }
  }

  static long pendingCount(InMemoryLaneSlot slot) {
    slot.lock.lock();
    try {
      return slot.outbox.size();
    } finally {
      slot.lock.unlock();
    }
  }
}
