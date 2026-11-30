package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.time.Instant;
import java.util.Objects;

public record LaneLease(
    LaneKey laneKey,
    long epoch,
    String ownerInstanceId,
    LaneLifecycleState state,
    Instant leaseNotAfter) {
  public LaneLease {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(ownerInstanceId, "ownerInstanceId required");
    Objects.requireNonNull(state, "state required");
    Objects.requireNonNull(leaseNotAfter, "leaseNotAfter required");
    if (epoch < 1) {
      throw new IllegalArgumentException("epoch must be >= 1");
    }
  }

  public boolean isValidAt(Instant now) {
    return state == LaneLifecycleState.ACTIVE && now.isBefore(leaseNotAfter);
  }
}
