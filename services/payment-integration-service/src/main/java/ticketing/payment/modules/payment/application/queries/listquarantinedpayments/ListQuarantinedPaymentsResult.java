package ticketing.payment.modules.payment.application.queries.listquarantinedpayments;

import java.util.List;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;

public record ListQuarantinedPaymentsResult(List<PaymentProviderView.QuarantineView> resolutions) {
  public ListQuarantinedPaymentsResult {
    resolutions = List.copyOf(resolutions);
  }
}
