package ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane;

import java.util.Objects;
import java.util.UUID;

public record RecoverLaneCommand(
    UUID performanceId,
    int laneId,
    String newOwnerInstanceId,
    int newLeaseSeconds,
    String newOwnerEndpoint) {
  public RecoverLaneCommand {
    Objects.requireNonNull(performanceId, "performanceId required");
    Objects.requireNonNull(newOwnerInstanceId, "newOwnerInstanceId required");
    if (laneId < 0 || newLeaseSeconds <= 0) {
      throw new IllegalArgumentException("Invalid lane recovery parameters");
    }
    if (newOwnerEndpoint == null) {
      newOwnerEndpoint = "";
    }
  }

  public RecoverLaneCommand(
      UUID performanceId, int laneId, String newOwnerInstanceId, int newLeaseSeconds) {
    this(performanceId, laneId, newOwnerInstanceId, newLeaseSeconds, "");
  }
}
