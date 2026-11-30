package ticketing.payment.modules.payment.application.queries.listpaymentproviders;

import java.util.Objects;
import ticketing.payment.modules.payment.application.models.PaymentProviderView;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;

public final class ListPaymentProvidersHandler {
  private final PaymentProviderRegistry providerRegistry;

  public ListPaymentProvidersHandler(PaymentProviderRegistry providerRegistry) {
    this.providerRegistry = Objects.requireNonNull(providerRegistry, "providerRegistry required");
  }

  public ListPaymentProvidersResult handle(ListPaymentProvidersQuery query) {
    Objects.requireNonNull(query, "query required");
    var views =
        providerRegistry.listAllCapabilities().stream()
            .map(
                c ->
                    new PaymentProviderView(
                        c.providerCode().value(),
                        c.displayName(),
                        c.enabled(),
                        c.supportedCurrencies(),
                        c.supportsIdempotentCreate(),
                        c.supportsExplicitCancel(),
                        c.supportsPartialRefund(),
                        c.supportsSynchronousStatusQuery(),
                        c.supportsSignedWebhooks()))
            .toList();
    return new ListPaymentProvidersResult(views);
  }
}
