package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record LaneKey(UUID performanceId, int laneId) {
  public LaneKey {
    Objects.requireNonNull(performanceId, "performanceId required");
    if (laneId < 0) {
      throw new IllegalArgumentException("laneId must be non-negative");
    }
  }

  /** ADR-01: Stable FIFO MessageGroupId across ALL epochs — MUST NEVER include epoch. */
  public String fifoGroupId() {
    return performanceId + ":" + laneId;
  }

  /** ADR-02: Redis Cluster hash-tag ensuring co-location of all lane keys in one hash slot. */
  public String redisHashTag() {
    return "{perf:" + performanceId + ":lane:" + laneId + "}";
  }
}
