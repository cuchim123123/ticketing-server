package ticketing.projection.modules.readmodel.presentation.http.applybookingevent;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventResult;

@RestController
public final class ApplyBookingEventController {
  private final ApplyBookingEventHandler handler;

  public ApplyBookingEventController(ApplyBookingEventHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/projections/events/booking")
  public ResponseEntity<ApplyBookingEventResponse> apply(
      @Valid @RequestBody ApplyBookingEventRequest request) {
    ApplyBookingEventResult res =
        handler.handle(
            new ApplyBookingEventCommand(
                request.eventId(),
                request.bookingId(),
                request.customerId(),
                request.bookingStatus(),
                request.paymentStatus(),
                request.fulfillmentStatus(),
                request.sourceVersion(),
                request.eventType(),
                request.payloadJson()));
    return ResponseEntity.ok(
        new ApplyBookingEventResponse(res.bookingId(), res.streamSequence(), res.duplicateEvent()));
  }
}
