package ticketing.booking.modules.booking.presentation.http.requestpaidcancellation;

import java.security.Principal;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.booking.modules.booking.application.commands.requestpaidcancellation.RequestPaidCancellationCommand;
import ticketing.booking.modules.booking.application.commands.requestpaidcancellation.RequestPaidCancellationHandler;
import ticketing.booking.modules.booking.application.commands.requestpaidcancellation.RequestPaidCancellationResult;

@RestController
public final class RequestPaidCancellationController {
  private final RequestPaidCancellationHandler handler;

  public RequestPaidCancellationController(RequestPaidCancellationHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/bookings/{bookingId}/cancel")
  public ResponseEntity<RequestPaidCancellationResponse> cancel(
      @PathVariable UUID bookingId,
      @RequestBody(required = false) RequestPaidCancellationRequest request,
      Principal principal) {
    String reason = request == null ? null : request.reason();
    RequestPaidCancellationResult res =
        handler.handle(
            new RequestPaidCancellationCommand(
                bookingId, UUID.fromString(principal.getName()), reason));
    return ResponseEntity.status(HttpStatus.ACCEPTED)
        .body(
            new RequestPaidCancellationResponse(
                res.bookingId(), res.bookingStatus(), res.updatedAt()));
  }
}
