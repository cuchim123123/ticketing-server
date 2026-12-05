package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import ticketing.inventoryreservation.modules.inventory.application.models.HandoffEnvelope;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * ADR-01 SQS FIFO ordered handoff port (inventory.persistence.fifo). Single SendMessage per
 * MUTATION_BATCH or SEAL with stable MessageGroupId = performance:lane. NEVER uses SendMessageBatch
 * or automatic DLQ removal.
 */
public interface FifoHandoffQueuePort {
  /**
   * Sends a single immutable MUTATION_BATCH. Returns true ONLY on positive broker ACK. Returns
   * false on ambiguous/lost ACK or timeout (caller MUST NOT return 201 HELD).
   */
  boolean sendMutationBatch(MutationBatch batch, Instant now);

  /** Sends a same-group SEAL(lane, oldEpoch, sealId) closing the old epoch stream. */
  boolean sendSeal(SealMarker seal, Instant now);

  List<HandoffEnvelope> receive(int maxMessages);

  void deleteMessage(String receiptHandle);

  default void deleteMessages(List<String> receiptHandles) {
    for (String handle : receiptHandles) {
      deleteMessage(handle);
    }
  }
}
