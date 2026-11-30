package ticketing.payment.modules.payment.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentProviderCapabilities;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;

public interface PaymentProviderRegistry {
  List<PaymentProviderCapabilities> listAllCapabilities();

  Optional<PaymentProviderPort> selectEnabledCapableProvider(
      ProviderCode preferredCodeOrNull, String currency, boolean requireExplicitCancel);

  Optional<PaymentProviderPort> findRegisteredForReconciliation(ProviderCode providerCode);
}
