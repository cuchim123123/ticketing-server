package ticketing.catalog.modules.performance.presentation.http.updateperformancedraft;

import java.util.Objects;
import java.util.UUID;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.commands.updateperformancedraft.UpdatePerformanceDraftCommand;
import ticketing.catalog.modules.performance.application.commands.updateperformancedraft.UpdatePerformanceDraftHandler;
import ticketing.catalog.modules.performance.application.commands.updateperformancedraft.UpdatePerformanceDraftResult;

@RestController
public final class UpdatePerformanceDraftController {
  private final UpdatePerformanceDraftHandler handler;

  public UpdatePerformanceDraftController(UpdatePerformanceDraftHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PatchMapping("/api/v1/admin/performances/{id}")
  public UpdatePerformanceDraftResponse update(
      @PathVariable("id") UUID performanceId, @RequestBody UpdatePerformanceDraftRequest req) {
    UpdatePerformanceDraftResult result =
        handler.handle(
            new UpdatePerformanceDraftCommand(
                performanceId,
                req.venueId(),
                req.startsAt(),
                req.endsAt(),
                req.lastSellableAt(),
                req.checkInOpensAt(),
                req.checkInClosesAt(),
                req.cancellationEnabled(),
                req.cancellationDeadline()));
    return new UpdatePerformanceDraftResponse(
        result.performanceId(),
        result.eventId(),
        result.venueId(),
        result.startsAt(),
        result.endsAt(),
        result.lastSellableAt(),
        result.checkInOpensAt(),
        result.checkInClosesAt(),
        result.cancellationEnabled(),
        result.cancellationDeadline(),
        result.status(),
        result.version(),
        result.updatedAt());
  }
}
