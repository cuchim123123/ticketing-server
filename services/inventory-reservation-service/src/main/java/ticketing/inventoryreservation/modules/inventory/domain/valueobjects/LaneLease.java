package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public record LaneLease(
    LaneKey laneKey,
    long epoch,
    String ownerInstanceId,
    LaneLifecycleState state,
    Instant leaseNotAfter,
    long version,
    String ownerEndpoint) {
  public LaneLease {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(ownerInstanceId, "ownerInstanceId required");
    Objects.requireNonNull(state, "state required");
    Objects.requireNonNull(leaseNotAfter, "leaseNotAfter required");
    if (ownerInstanceId.isBlank()) {
      throw new IllegalArgumentException("ownerInstanceId must not be blank");
    }
    if (epoch < 1) {
      throw new IllegalArgumentException("epoch must be >= 1");
    }
    if (version < 1) {
      version = 1L;
    }
    if (ownerEndpoint == null) {
      ownerEndpoint = "";
    }
  }

  public LaneLease(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      LaneLifecycleState state,
      Instant leaseNotAfter,
      long version) {
    this(laneKey, epoch, ownerInstanceId, state, leaseNotAfter, version, "");
  }

  public LaneLease(
      LaneKey laneKey,
      long epoch,
      String ownerInstanceId,
      LaneLifecycleState state,
      Instant leaseNotAfter) {
    this(laneKey, epoch, ownerInstanceId, state, leaseNotAfter, 1L, "");
  }

  public boolean isValidAt(Instant now) {
    return state == LaneLifecycleState.ACTIVE && now.isBefore(leaseNotAfter);
  }

  public boolean isOwnedAndValidAt(
      String expectedOwnerInstanceId, Instant now, Duration clockSkewMargin) {
    if (expectedOwnerInstanceId == null || expectedOwnerInstanceId.isBlank()) {
      return false;
    }
    Duration margin = clockSkewMargin == null ? Duration.ZERO : clockSkewMargin;
    return state == LaneLifecycleState.ACTIVE
        && expectedOwnerInstanceId.equals(ownerInstanceId)
        && now.plus(margin).isBefore(leaseNotAfter);
  }
}
