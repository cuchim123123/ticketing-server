package ticketing.catalog.modules.performance.presentation.http.rescheduleperformance;

import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.commands.rescheduleperformance.ReschedulePerformanceCommand;
import ticketing.catalog.modules.performance.application.commands.rescheduleperformance.ReschedulePerformanceHandler;
import ticketing.catalog.modules.performance.application.commands.rescheduleperformance.ReschedulePerformanceResult;

@RestController
public final class ReschedulePerformanceController {
  private final ReschedulePerformanceHandler handler;

  public ReschedulePerformanceController(ReschedulePerformanceHandler handler) {
    this.handler = handler;
  }

  @PostMapping("/api/v1/admin/performances/{performanceId}/reschedule")
  public ResponseEntity<ReschedulePerformanceResponse> reschedule(
      @PathVariable UUID performanceId, @RequestBody ReschedulePerformanceRequest request) {
    ReschedulePerformanceResult result =
        handler.handle(
            new ReschedulePerformanceCommand(
                performanceId,
                request.venueId(),
                request.startsAt(),
                request.endsAt(),
                request.lastSellableAt(),
                request.checkInOpensAt(),
                request.checkInClosesAt(),
                request.cancellationEnabled(),
                request.cancellationDeadline(),
                request.operationId()));
    return ResponseEntity.ok(
        new ReschedulePerformanceResponse(
            result.performanceId(),
            result.venueId(),
            result.startsAt(),
            result.endsAt(),
            result.lastSellableAt(),
            result.checkInOpensAt(),
            result.checkInClosesAt(),
            result.status(),
            result.version(),
            result.updatedAt()));
  }
}
