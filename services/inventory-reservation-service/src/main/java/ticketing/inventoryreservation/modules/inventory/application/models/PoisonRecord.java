package ticketing.inventoryreservation.modules.inventory.application.models;

import java.time.Instant;
import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;

public record PoisonRecord(
    String poisonId,
    LaneKey laneKey,
    long epoch,
    String messageId,
    String reason,
    Instant stagedAt,
    String fifoGroupId,
    String deduplicationId,
    Long fromSeq,
    Long toSeq,
    Long expectedSeq,
    String rawPayload) {
  public PoisonRecord {
    Objects.requireNonNull(poisonId, "poisonId required");
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(messageId, "messageId required");
    Objects.requireNonNull(reason, "reason required");
    Objects.requireNonNull(stagedAt, "stagedAt required");
    if (fifoGroupId == null || fifoGroupId.isBlank()) {
      fifoGroupId = laneKey.fifoGroupId();
    }
    if (deduplicationId == null) {
      deduplicationId = "";
    }
    if (rawPayload == null) {
      rawPayload = "";
    }
  }

  public PoisonRecord(
      String poisonId,
      LaneKey laneKey,
      long epoch,
      String messageId,
      String reason,
      Instant stagedAt) {
    this(
        poisonId,
        laneKey,
        epoch,
        messageId,
        reason,
        stagedAt,
        laneKey.fifoGroupId(),
        "",
        null,
        null,
        null,
        "");
  }
}
