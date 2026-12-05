package ticketing.inventoryreservation.modules.inventory.application.models;

import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;

public record LaneMutationReceipt(
    LaneKey laneKey,
    long epoch,
    long sequence,
    boolean replayed,
    boolean alreadyAcked,
    String outcomeCode) {
  public LaneMutationReceipt {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(outcomeCode, "outcomeCode required");
    if (epoch < 1) {
      throw new IllegalArgumentException("epoch must be >= 1");
    }
  }
}
