package ticketing.payment.modules.payment.presentation.http.getpaymentsessionbybooking;

import java.util.Objects;
import java.util.UUID;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.payment.modules.payment.application.exceptions.PaymentAccessDeniedException;
import ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking.GetPaymentSessionByBookingHandler;
import ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking.GetPaymentSessionByBookingQuery;

@RestController
public final class GetPaymentSessionByBookingController {
  private final GetPaymentSessionByBookingHandler handler;

  public GetPaymentSessionByBookingController(GetPaymentSessionByBookingHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/payment-sessions/by-booking/{bookingId}")
  public GetPaymentSessionByBookingResponse get(
      @PathVariable("bookingId") UUID bookingId, Authentication authentication) {
    if (authentication == null || authentication.getName() == null) {
      throw new PaymentAccessDeniedException("Authentication required");
    }
    boolean privileged =
        authentication.getAuthorities().stream()
            .anyMatch(
                a ->
                    "ROLE_ORGANIZER_ADMIN".equals(a.getAuthority())
                        || "ROLE_INTERNAL_SERVICE".equals(a.getAuthority()));
    UUID requesterId = UUID.fromString(authentication.getName());
    return new GetPaymentSessionByBookingResponse(
        handler
            .handle(new GetPaymentSessionByBookingQuery(bookingId, requesterId, privileged))
            .session());
  }
}
