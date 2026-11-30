package ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot;

import java.util.List;
import java.util.UUID;
import ticketing.projection.modules.readmodel.application.models.LaneAvailabilityInput;

public record ApplyAvailabilitySnapshotCommand(
    UUID eventId,
    UUID performanceId,
    UUID offerId,
    UUID categoryId,
    String inventorySourceType,
    long sourceVersion,
    List<LaneAvailabilityInput> lanes) {
  public ApplyAvailabilitySnapshotCommand {
    lanes = List.copyOf(lanes);
  }
}
