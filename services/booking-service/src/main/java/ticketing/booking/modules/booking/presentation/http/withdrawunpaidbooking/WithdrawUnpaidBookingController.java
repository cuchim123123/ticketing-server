package ticketing.booking.modules.booking.presentation.http.withdrawunpaidbooking;

import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.booking.modules.booking.application.commands.withdrawunpaidbooking.WithdrawUnpaidBookingCommand;
import ticketing.booking.modules.booking.application.commands.withdrawunpaidbooking.WithdrawUnpaidBookingHandler;
import ticketing.booking.modules.booking.application.commands.withdrawunpaidbooking.WithdrawUnpaidBookingResult;

@RestController
public final class WithdrawUnpaidBookingController {
  private final WithdrawUnpaidBookingHandler handler;

  public WithdrawUnpaidBookingController(WithdrawUnpaidBookingHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/bookings/{bookingId}/withdraw")
  public ResponseEntity<WithdrawUnpaidBookingResponse> withdraw(
      @PathVariable UUID bookingId,
      @RequestBody(required = false) WithdrawUnpaidBookingRequest request,
      Principal principal) {
    String reason = request == null ? null : request.reason();
    WithdrawUnpaidBookingResult res =
        handler.handle(
            new WithdrawUnpaidBookingCommand(
                bookingId, UUID.fromString(principal.getName()), reason));
    return ResponseEntity.status(HttpStatus.ACCEPTED)
        .body(
            new WithdrawUnpaidBookingResponse(
                res.bookingId(),
                res.bookingStatus(),
                res.recordedIntentType(),
                res.intentRecordedAt(),
                res.waitingForReleaseAuthorization()));
  }
}
