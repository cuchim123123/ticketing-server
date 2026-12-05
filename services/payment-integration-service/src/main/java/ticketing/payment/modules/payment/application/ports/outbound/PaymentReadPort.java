package ticketing.payment.modules.payment.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;

public interface PaymentReadPort {
  Optional<PaymentProviderView.SessionView> findSessionByBookingId(UUID bookingId);

  List<PaymentProviderView.QuarantineView> listQuarantined();

  default Optional<PerformancePaymentGateView> findPerformancePaymentGate(UUID performanceId) {
    return Optional.empty();
  }

  record PerformancePaymentGateView(UUID performanceId, String gateStatus, Instant updatedAt) {}
}
