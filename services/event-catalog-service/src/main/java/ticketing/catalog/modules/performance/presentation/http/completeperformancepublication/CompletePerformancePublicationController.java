package ticketing.catalog.modules.performance.presentation.http.completeperformancepublication;

import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationCommand;
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationHandler;
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationResult;

@RestController
public final class CompletePerformancePublicationController {
  private final CompletePerformancePublicationHandler handler;

  public CompletePerformancePublicationController(CompletePerformancePublicationHandler handler) {
    this.handler = handler;
  }

  @PostMapping("/api/v1/internal/performances/{performanceId}/publication-ack")
  public ResponseEntity<CompletePerformancePublicationResponse> acknowledge(
      @PathVariable UUID performanceId,
      @Valid @RequestBody CompletePerformancePublicationRequest request) {
    CompletePerformancePublicationResult result =
        handler.handle(
            new CompletePerformancePublicationCommand(
                performanceId, request.messageId(), request.operationId(), request.producer()));
    return ResponseEntity.ok(
        new CompletePerformancePublicationResponse(
            result.performanceId(),
            result.status(),
            result.duplicateDelivery(),
            result.updatedAt()));
  }
}
