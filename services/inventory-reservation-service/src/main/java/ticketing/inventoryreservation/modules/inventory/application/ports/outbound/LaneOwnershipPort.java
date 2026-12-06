package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;

/** Distributed lane lease ownership and fencing boundary for this process incarnation. */
public interface LaneOwnershipPort {
  String ownerInstanceId();

  default String ownerEndpoint() {
    return "";
  }

  Duration clockSkewMargin();

  LaneLease acquireInitialLease(LaneKey laneKey, Instant now, int leaseSeconds);

  LaneLease requireOwnedActiveLease(LaneKey laneKey, Instant now);

  boolean verifyOwnedAndValid(LaneKey laneKey, long expectedEpoch, Instant now);

  default boolean hasFreshLocalOwnership(LaneKey laneKey, Instant now) {
    return false;
  }

  default List<LaneLease> locallyOwnedActiveLeases(Instant now) {
    return List.of();
  }

  int renewOwnedActiveLeases(Instant now, int leaseSeconds);

  void invalidateLocalLease(LaneKey laneKey);
}
