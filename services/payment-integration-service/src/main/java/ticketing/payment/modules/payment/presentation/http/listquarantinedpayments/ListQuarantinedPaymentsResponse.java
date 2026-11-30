package ticketing.payment.modules.payment.presentation.http.listquarantinedpayments;

import java.util.List;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;

public record ListQuarantinedPaymentsResponse(
    List<PaymentProviderView.QuarantineView> resolutions) {
  public ListQuarantinedPaymentsResponse {
    resolutions = List.copyOf(resolutions);
  }
}
