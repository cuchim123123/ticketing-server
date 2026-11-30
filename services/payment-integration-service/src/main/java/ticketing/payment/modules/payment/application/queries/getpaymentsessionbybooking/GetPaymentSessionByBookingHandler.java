package ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking;

import java.util.Objects;
import ticketing.payment.modules.payment.application.exceptions.PaymentSessionNotFoundException;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;

public final class GetPaymentSessionByBookingHandler {
  private final PaymentSessionRepository repository;

  public GetPaymentSessionByBookingHandler(PaymentSessionRepository repository) {
    this.repository = Objects.requireNonNull(repository, "repository required");
  }

  public GetPaymentSessionByBookingResult handle(GetPaymentSessionByBookingQuery query) {
    Objects.requireNonNull(query, "query required");
    PaymentSession session =
        repository
            .findByBookingId(query.bookingId())
            .orElseThrow(
                () ->
                    new PaymentSessionNotFoundException(
                        "Payment session not found for booking: " + query.bookingId()));
    var attempts =
        session.attempts().stream()
            .map(
                a ->
                    new PaymentProviderView.AttemptView(
                        a.id().value(),
                        a.providerCode().value(),
                        a.attemptNumber(),
                        a.idempotencyKey(),
                        a.providerReference(),
                        a.status().name(),
                        a.isDefinitivelyNonCollectible(),
                        a.failureReason(),
                        a.createdAt(),
                        a.updatedAt()))
            .toList();
    return new GetPaymentSessionByBookingResult(
        new PaymentProviderView.SessionView(
            session.id().value(),
            session.bookingId(),
            session.performanceId(),
            session.customerId(),
            session.amount().amountMinorUnits(),
            session.amount().currency(),
            session.initiationGateStatus().name(),
            session.collectionStatus().name(),
            session.activeProviderCode() == null ? null : session.activeProviderCode().value(),
            session.collectedProviderCode() == null
                ? null
                : session.collectedProviderCode().value(),
            session.isSafeForUnpaidRelease(),
            session.version(),
            session.createdAt(),
            session.updatedAt(),
            attempts));
  }
}
