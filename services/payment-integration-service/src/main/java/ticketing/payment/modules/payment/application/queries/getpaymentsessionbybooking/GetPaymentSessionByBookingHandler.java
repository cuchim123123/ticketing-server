package ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking;

import java.util.Objects;
import ticketing.payment.modules.payment.application.exceptions.PaymentAccessDeniedException;
import ticketing.payment.modules.payment.application.exceptions.PaymentSessionNotFoundException;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentReadPort;

public final class GetPaymentSessionByBookingHandler {
  private final PaymentReadPort readPort;

  public GetPaymentSessionByBookingHandler(PaymentReadPort readPort) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
  }

  public GetPaymentSessionByBookingResult handle(GetPaymentSessionByBookingQuery query) {
    Objects.requireNonNull(query, "query required");
    PaymentProviderView.SessionView session =
        readPort
            .findSessionByBookingId(query.bookingId())
            .orElseThrow(
                () ->
                    new PaymentSessionNotFoundException(
                        "Payment session not found for booking: " + query.bookingId()));
    if (!query.privileged()
        && (query.requesterId() == null || !session.customerId().equals(query.requesterId()))) {
      throw new PaymentAccessDeniedException(
          "Customer does not own payment session for booking: " + query.bookingId());
    }
    return new GetPaymentSessionByBookingResult(session);
  }
}
