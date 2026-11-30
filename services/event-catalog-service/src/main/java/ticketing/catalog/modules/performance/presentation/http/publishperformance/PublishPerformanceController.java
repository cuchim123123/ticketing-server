package ticketing.catalog.modules.performance.presentation.http.publishperformance;

import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.commands.publishperformance.PublishPerformanceCommand;
import ticketing.catalog.modules.performance.application.commands.publishperformance.PublishPerformanceHandler;
import ticketing.catalog.modules.performance.application.commands.publishperformance.PublishPerformanceResult;

@RestController
public final class PublishPerformanceController {
  private final PublishPerformanceHandler handler;

  public PublishPerformanceController(PublishPerformanceHandler handler) {
    this.handler = handler;
  }

  @PostMapping("/api/v1/admin/performances/{performanceId}/publish")
  public ResponseEntity<PublishPerformanceResponse> publish(
      @PathVariable UUID performanceId,
      @RequestBody(required = false) PublishPerformanceRequest request) {
    UUID opId = request == null ? null : request.operationId();
    PublishPerformanceResult result =
        handler.handle(new PublishPerformanceCommand(performanceId, opId));
    return ResponseEntity.status(HttpStatus.ACCEPTED)
        .body(
            new PublishPerformanceResponse(
                result.performanceId(),
                result.status(),
                result.operationId(),
                result.activeCategoryCount(),
                result.updatedAt()));
  }
}
