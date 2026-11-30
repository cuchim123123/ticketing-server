package ticketing.catalog.modules.performance.presentation.http.createperformance;

import jakarta.validation.Valid;
import java.net.URI;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.commands.createperformance.CreatePerformanceCommand;
import ticketing.catalog.modules.performance.application.commands.createperformance.CreatePerformanceHandler;
import ticketing.catalog.modules.performance.application.commands.createperformance.CreatePerformanceResult;

@RestController
public final class CreatePerformanceController {
  private final CreatePerformanceHandler handler;

  public CreatePerformanceController(CreatePerformanceHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/admin/events/{id}/performances")
  public ResponseEntity<CreatePerformanceResponse> create(
      @PathVariable("id") UUID eventId, @Valid @RequestBody CreatePerformanceRequest req) {
    CreatePerformanceResult result =
        handler.handle(
            new CreatePerformanceCommand(
                eventId,
                req.venueId(),
                req.startsAt(),
                req.endsAt(),
                req.lastSellableAt(),
                req.checkInOpensAt(),
                req.checkInClosesAt(),
                req.cancellationEnabled(),
                req.cancellationDeadline()));
    return ResponseEntity.created(URI.create("/api/v1/performances/" + result.performanceId()))
        .body(
            new CreatePerformanceResponse(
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
                result.createdAt()));
  }
}
