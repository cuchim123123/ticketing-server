package ticketing.payment.modules.payment.presentation.http.listpaymentproviders;

import java.util.List;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;

public record ListPaymentProvidersResponse(List<PaymentProviderView> providers) {
  public ListPaymentProvidersResponse {
    providers = List.copyOf(providers);
  }
}
