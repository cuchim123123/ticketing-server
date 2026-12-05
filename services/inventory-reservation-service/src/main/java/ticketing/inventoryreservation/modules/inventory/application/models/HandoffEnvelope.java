package ticketing.inventoryreservation.modules.inventory.application.models;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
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
    Instant enqueuedAt,
    boolean malformed,
    String rawPayload,
    String parseError) {
  public HandoffEnvelope {
    Objects.requireNonNull(messageId, "messageId required");
    Objects.requireNonNull(fifoGroupId, "fifoGroupId required");
    Objects.requireNonNull(deduplicationId, "deduplicationId required");
    Objects.requireNonNull(enqueuedAt, "enqueuedAt required");
    if (malformed) {
      if (rawPayload == null) {
        rawPayload = "";
      }
      if (parseError == null || parseError.isBlank()) {
        parseError = "MALFORMED_HANDOFF_PAYLOAD";
      }
    } else if ((mutationBatch == null) == (sealMarker == null)) {
      throw new IllegalArgumentException(
          "Exactly one of mutationBatch or sealMarker must be set for non-malformed envelope");
    }
    if (rawPayload == null) {
      rawPayload = "";
    }
  }

  public HandoffEnvelope(
      String messageId,
      String receiptHandle,
      String fifoGroupId,
      String deduplicationId,
      MutationBatch mutationBatch,
      SealMarker sealMarker,
      Instant enqueuedAt) {
    this(
        messageId,
        receiptHandle,
        fifoGroupId,
        deduplicationId,
        mutationBatch,
        sealMarker,
        enqueuedAt,
        false,
        "",
        null);
  }

  public static HandoffEnvelope malformed(
      String messageId,
      String receiptHandle,
      String fifoGroupId,
      String deduplicationId,
      String rawPayload,
      String parseError,
      Instant receivedAt) {
    return new HandoffEnvelope(
        messageId,
        receiptHandle,
        fifoGroupId,
        deduplicationId,
        null,
        null,
        receivedAt,
        true,
        rawPayload,
        parseError);
  }

  public boolean isSeal() {
    return !malformed && sealMarker != null;
  }

  public LaneKey laneKey() {
    if (isSeal()) {
      return sealMarker.laneKey();
    }
    if (mutationBatch != null) {
      return mutationBatch.laneKey();
    }
    return parseLaneKeyFromGroupId(fifoGroupId);
  }

  private static LaneKey parseLaneKeyFromGroupId(String groupId) {
    if (groupId != null) {
      int colon = groupId.lastIndexOf(':');
      if (colon > 0 && colon < groupId.length() - 1) {
        try {
          UUID perfId = UUID.fromString(groupId.substring(0, colon));
          int laneId = Integer.parseInt(groupId.substring(colon + 1));
          return new LaneKey(perfId, laneId);
        } catch (IllegalArgumentException ex) {
          return new LaneKey(new UUID(0L, 0L), 0);
        }
      }
    }
    return new LaneKey(new UUID(0L, 0L), 0);
  }
}
