package ticketing.booking.modules.booking.presentation.http.materializebooking;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingCommand;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingHandler;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingResult;

@RestController
public final class MaterializeBookingController {
  private final MaterializeBookingHandler handler;

  public MaterializeBookingController(MaterializeBookingHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/bookings/materialize")
  public ResponseEntity<MaterializeBookingResponse> materialize(
      @Valid @RequestBody MaterializeBookingRequest request) {
    MaterializeBookingResult res =
        handler.handle(
            new MaterializeBookingCommand(
                request.messageId(),
                request.operationId(),
                request.reservationId(),
                request.customerId(),
                request.eventId(),
                request.performanceId(),
                request.campaignId(),
                request.offerId(),
                request.categoryId(),
                request.quantity(),
                request.unitPriceMinor(),
                request.currency(),
                request.checkoutDeadline(),
                request.cancellationEnabled(),
                request.cancellationDeadline(),
                request.checkInClosesAt()));
    return ResponseEntity.status(res.duplicateDelivery() ? HttpStatus.OK : HttpStatus.CREATED)
        .body(
            new MaterializeBookingResponse(
                res.bookingId(),
                res.reservationId(),
                res.bookingStatus(),
                res.paymentStatus(),
                res.totalAmountMinor(),
                res.currency(),
                res.duplicateDelivery(),
                res.createdAt()));
  }
}
