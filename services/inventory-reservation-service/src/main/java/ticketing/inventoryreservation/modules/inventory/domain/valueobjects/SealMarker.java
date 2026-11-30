package ticketing.inventoryreservation.modules.inventory.domain.valueobjects;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** ADR-01 same-group SEAL marker closing an old epoch in inventory.persistence.fifo. */
public record SealMarker(LaneKey laneKey, long oldEpoch, UUID sealId, Instant sealedAt) {
  public SealMarker {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(sealId, "sealId required");
    Objects.requireNonNull(sealedAt, "sealedAt required");
    if (oldEpoch < 1) {
      throw new IllegalArgumentException("oldEpoch must be >= 1");
    }
  }
}
