package ticketing.booking.modules.booking.presentation.http.handleorganizercancellation;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationCommand;
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationHandler;
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationResult;

@RestController
public final class HandleOrganizerCancellationController {
  private final HandleOrganizerCancellationHandler handler;

  public HandleOrganizerCancellationController(HandleOrganizerCancellationHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/bookings/organizer-cancellation")
  public ResponseEntity<HandleOrganizerCancellationResponse> cancelForPerformance(
      @Valid @RequestBody HandleOrganizerCancellationRequest request) {
    HandleOrganizerCancellationResult res =
        handler.handle(
            new HandleOrganizerCancellationCommand(
                request.performanceId(),
                request.messageId(),
                request.operationId(),
                request.reason()));
    return ResponseEntity.ok(
        new HandleOrganizerCancellationResponse(
            res.performanceId(),
            res.affectedBookings(),
            res.refundFlowsTriggered(),
            res.unpaidClosuresTriggered(),
            res.duplicateDelivery()));
  }
}
