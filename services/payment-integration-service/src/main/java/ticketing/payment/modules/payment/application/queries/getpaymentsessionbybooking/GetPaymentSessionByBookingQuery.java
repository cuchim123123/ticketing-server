package ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking;

import java.util.UUID;

public record GetPaymentSessionByBookingQuery(
    UUID bookingId, UUID requesterId, boolean privileged) {
  public GetPaymentSessionByBookingQuery(UUID bookingId) {
    this(bookingId, null, true);
  }
}
