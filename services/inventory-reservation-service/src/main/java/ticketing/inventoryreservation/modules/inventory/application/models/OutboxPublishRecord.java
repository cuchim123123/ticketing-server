package ticketing.inventoryreservation.modules.inventory.application.models;

import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;

/** Complete publishable mutation record persisted atomically in Redis outbox by Lua. */
public record OutboxPublishRecord(
    LaneKey laneKey, long epoch, long sequence, String ownerInstanceId, MutationRecord record) {
  public OutboxPublishRecord {
    Objects.requireNonNull(laneKey, "laneKey required");
    Objects.requireNonNull(ownerInstanceId, "ownerInstanceId required");
    Objects.requireNonNull(record, "record required");
    if (epoch < 1 || sequence < 1 || record.sequence() != sequence || record.epoch() != epoch) {
      throw new IllegalArgumentException("OutboxPublishRecord epoch/sequence mismatch");
    }
  }
}
