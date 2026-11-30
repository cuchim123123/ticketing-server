package ticketing.inventoryreservation.modules.inventory.application.models;

import java.time.Instant;
import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

public record HandoffEnvelope(
    String messageId,
    String receiptHandle,
    String fifoGroupId,
    String deduplicationId,
    MutationBatch mutationBatch,
    SealMarker sealMarker,
    Instant enqueuedAt) {
  public HandoffEnvelope {
    Objects.requireNonNull(messageId, "messageId required");
    Objects.requireNonNull(fifoGroupId, "fifoGroupId required");
    Objects.requireNonNull(deduplicationId, "deduplicationId required");
    Objects.requireNonNull(enqueuedAt, "enqueuedAt required");
    if ((mutationBatch == null) == (sealMarker == null)) {
      throw new IllegalArgumentException("Exactly one of mutationBatch or sealMarker must be set");
    }
  }

  public boolean isSeal() {
    return sealMarker != null;
  }

  public LaneKey laneKey() {
    return isSeal() ? sealMarker.laneKey() : mutationBatch.laneKey();
  }
}
