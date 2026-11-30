package ticketing.inventoryreservation.modules.inventory.application.models;

import java.time.Instant;
import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;

public record JournalCheckpoint(
    LaneKey laneKey,
    long epoch,
    long lastAppliedSeq,
    String lastAppliedHash,
    boolean sealed,
    Long sealedThroughSeq,
    Instant updatedAt) {
  public JournalCheckpoint {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(lastAppliedHash, "lastAppliedHash required");
    Objects.requireNonNull(updatedAt, "updatedAt required");
  }
}
