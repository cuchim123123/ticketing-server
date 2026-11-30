package ticketing.inventoryreservation.modules.inventory.domain.policies;

import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;

/** ADR-02 deterministic lane routing: hash(performanceId, customerId) % laneCount. */
public final class LaneRouter {
  private LaneRouter() {}

  public static LaneKey assignLane(UUID performanceId, UUID customerId, int laneCount) {
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(customerId, "customerId required");
    if (laneCount <= 0) {
      throw new IllegalArgumentException("laneCount must be positive");
    }
    String key = performanceId + ":" + customerId;
    long hash = 0xcbf29ce484222325L;
    for (int i = 0; i < key.length(); i++) {
      hash ^= key.charAt(i);
      hash *= 0x100000001b3L;
    }
    int laneId = Math.floorMod(Long.hashCode(hash), laneCount);
    return new LaneKey(performanceId, laneId);
  }
}
