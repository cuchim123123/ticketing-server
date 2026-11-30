package ticketing.projection.modules.readmodel.presentation.http.applyavailabilitysnapshot;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.List;
import java.util.UUID;
import ticketing.projection.modules.readmodel.application.models.LaneAvailabilityInput;

public record ApplyAvailabilitySnapshotRequest(
    UUID eventId,
    @NotNull UUID performanceId,
    @NotNull UUID offerId,
    @NotNull UUID categoryId,
    @NotBlank String inventorySourceType,
    long sourceVersion,
    @NotNull List<LaneAvailabilityInput> lanes) {
  public ApplyAvailabilitySnapshotRequest {
    lanes = lanes == null ? List.of() : List.copyOf(lanes);
  }
}
