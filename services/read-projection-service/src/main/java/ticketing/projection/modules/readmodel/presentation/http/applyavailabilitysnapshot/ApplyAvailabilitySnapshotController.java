package ticketing.projection.modules.readmodel.presentation.http.applyavailabilitysnapshot;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotCommand;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotHandler;
import ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot.ApplyAvailabilitySnapshotResult;

@RestController
public final class ApplyAvailabilitySnapshotController {
  private final ApplyAvailabilitySnapshotHandler handler;

  public ApplyAvailabilitySnapshotController(ApplyAvailabilitySnapshotHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/projections/events/availability")
  public ResponseEntity<ApplyAvailabilitySnapshotResponse> apply(
      @Valid @RequestBody ApplyAvailabilitySnapshotRequest request) {
    ApplyAvailabilitySnapshotResult res =
        handler.handle(
            new ApplyAvailabilitySnapshotCommand(
                request.eventId(),
                request.performanceId(),
                request.offerId(),
                request.categoryId(),
                request.inventorySourceType(),
                request.sourceVersion(),
                request.lanes()));
    return ResponseEntity.ok(
        new ApplyAvailabilitySnapshotResponse(
            res.performanceId(),
            res.offerId(),
            res.computedAvailableQuantity(),
            res.applied(),
            res.publicSnapshotUpdated()));
  }
}
