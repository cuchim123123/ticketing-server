package ticketing.booking.modules.booking.presentation.http.handlerefundsettled;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.booking.modules.booking.application.commands.handlerefundsettled.HandleRefundSettledCommand;
import ticketing.booking.modules.booking.application.commands.handlerefundsettled.HandleRefundSettledHandler;
import ticketing.booking.modules.booking.application.commands.handlerefundsettled.HandleRefundSettledResult;

@RestController
public final class HandleRefundSettledController {
  private final HandleRefundSettledHandler handler;

  public HandleRefundSettledController(HandleRefundSettledHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/bookings/{bookingId}/refund-settled")
  public ResponseEntity<HandleRefundSettledResponse> settle(
      @PathVariable UUID bookingId, @RequestBody HandleRefundSettledRequest request) {
    HandleRefundSettledResult res =
        handler.handle(
            new HandleRefundSettledCommand(
                bookingId,
                request.messageId(),
                request.operationId(),
                request.providerRefundReference()));
    return ResponseEntity.ok(
        new HandleRefundSettledResponse(
            res.bookingId(),
            res.bookingStatus(),
            res.paymentStatus(),
            res.duplicateDelivery(),
            res.updatedAt()));
  }
}
