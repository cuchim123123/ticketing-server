package ticketing.payment.modules.payment.application.queries.listpaymentproviders;

import java.util.List;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;

public record ListPaymentProvidersResult(List<PaymentProviderView> providers) {
  public ListPaymentProvidersResult {
    providers = List.copyOf(providers);
  }
}
