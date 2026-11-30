package ticketing.catalog.modules.performance.presentation.http.initiateperformancecancellation;

import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.commands.initiateperformancecancellation.InitiatePerformanceCancellationCommand;
import ticketing.catalog.modules.performance.application.commands.initiateperformancecancellation.InitiatePerformanceCancellationHandler;
import ticketing.catalog.modules.performance.application.commands.initiateperformancecancellation.InitiatePerformanceCancellationResult;

@RestController
public final class InitiatePerformanceCancellationController {
  private final InitiatePerformanceCancellationHandler handler;

  public InitiatePerformanceCancellationController(InitiatePerformanceCancellationHandler handler) {
    this.handler = handler;
  }

  @PostMapping("/api/v1/admin/performances/{performanceId}/cancel")
  public ResponseEntity<InitiatePerformanceCancellationResponse> cancel(
      @PathVariable UUID performanceId,
      @RequestBody(required = false) InitiatePerformanceCancellationRequest request) {
    String reason = request == null ? null : request.reason();
    UUID opId = request == null ? null : request.operationId();
    InitiatePerformanceCancellationResult result =
        handler.handle(new InitiatePerformanceCancellationCommand(performanceId, reason, opId));
    return ResponseEntity.status(HttpStatus.ACCEPTED)
        .body(
            new InitiatePerformanceCancellationResponse(
                result.performanceId(),
                result.status(),
                result.operationId(),
                result.requiredBarrierParticipants(),
                result.cancellationEffective(),
                result.financialResolutionComplete(),
                result.updatedAt()));
  }
}
