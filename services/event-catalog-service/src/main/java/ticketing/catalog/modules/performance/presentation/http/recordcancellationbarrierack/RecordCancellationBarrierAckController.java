package ticketing.catalog.modules.performance.presentation.http.recordcancellationbarrierack;

import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckCommand;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckHandler;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckResult;

@RestController
public final class RecordCancellationBarrierAckController {
  private final RecordCancellationBarrierAckHandler handler;

  public RecordCancellationBarrierAckController(RecordCancellationBarrierAckHandler handler) {
    this.handler = handler;
  }

  @PostMapping("/api/v1/internal/performances/{performanceId}/cancellation-barrier-ack")
  public ResponseEntity<RecordCancellationBarrierAckResponse> acknowledge(
      @PathVariable UUID performanceId,
      @Valid @RequestBody RecordCancellationBarrierAckRequest request) {
    RecordCancellationBarrierAckResult result =
        handler.handle(
            new RecordCancellationBarrierAckCommand(
                performanceId,
                request.participant(),
                request.messageId(),
                request.operationId(),
                request.sealedReservationCount()));
    return ResponseEntity.ok(
        new RecordCancellationBarrierAckResponse(
            result.performanceId(),
            result.status(),
            result.acknowledgedParticipants(),
            result.duplicateDelivery(),
            result.cancellationEffective(),
            result.financialResolutionComplete(),
            result.sealedReservationCount(),
            result.updatedAt()));
  }
}
