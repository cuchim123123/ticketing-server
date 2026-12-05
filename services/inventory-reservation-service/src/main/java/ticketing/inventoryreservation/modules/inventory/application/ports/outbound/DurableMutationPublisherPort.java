package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.time.Instant;
import ticketing.inventoryreservation.modules.inventory.application.models.DurablePublishOutcome;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;

/**
 * Ownership-aware ordered publisher draining the atomic Redis Lua outbox into SQS FIFO with bounded
 * group commit, immutable batch identities, retries, backpressure, and contiguous-prefix
 * acknowledgement. Business command handlers MUST publish exclusively through this port and NEVER
 * invoke {@link FifoHandoffQueuePort} directly.
 */
public interface DurableMutationPublisherPort {
  void checkBackpressure(LaneKey laneKey);

  DurablePublishOutcome awaitDurablePrefix(
      LaneKey laneKey, LaneLease expectedLease, long targetSeq, Instant now);

  int flushPending(LaneKey laneKey, LaneLease expectedLease, Instant now);

  default void onJournalApplied(LaneKey laneKey, long epoch, long appliedSeq) {}

  void resetLane(LaneKey laneKey);
}
