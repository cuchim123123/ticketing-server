package ticketing.booking.modules.booking.presentation.http.startcheckout;

import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.booking.modules.booking.application.commands.startcheckout.StartCheckoutCommand;
import ticketing.booking.modules.booking.application.commands.startcheckout.StartCheckoutHandler;
import ticketing.booking.modules.booking.application.commands.startcheckout.StartCheckoutResult;

@RestController
public final class StartCheckoutController {
  private final StartCheckoutHandler handler;

  public StartCheckoutController(StartCheckoutHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/bookings/{bookingId}/checkout")
  public ResponseEntity<StartCheckoutResponse> start(
      @PathVariable UUID bookingId,
      @RequestBody(required = false) StartCheckoutRequest request,
      Principal principal) {
    UUID sessionId = request == null ? null : request.paymentSessionId();
    StartCheckoutResult res =
        handler.handle(
            new StartCheckoutCommand(bookingId, UUID.fromString(principal.getName()), sessionId));
    return ResponseEntity.ok(
        new StartCheckoutResponse(
            res.bookingId(),
            res.bookingStatus(),
            res.paymentStatus(),
            res.paymentSessionId(),
            res.checkoutDeadline(),
            res.totalAmountMinor(),
            res.currency()));
  }
}
