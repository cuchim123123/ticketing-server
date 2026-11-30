package ticketing.payment.modules.payment.infrastructure.providers;

import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentProviderCapabilities;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;

public final class ConfiguredPaymentProviderRegistry implements PaymentProviderRegistry {
  private final Map<ProviderCode, PaymentProviderPort> adapters;

  public ConfiguredPaymentProviderRegistry(List<PaymentProviderPort> providers) {
    Objects.requireNonNull(providers, "providers required");
    Map<ProviderCode, PaymentProviderPort> indexed = new LinkedHashMap<>();
    for (PaymentProviderPort adapter : providers) {
      ProviderCode code = adapter.capabilities().providerCode();
      if (indexed.containsKey(code)) {
        throw new IllegalArgumentException(
            "Duplicate payment provider adapter registered for code: " + code.value());
      }
      indexed.put(code, adapter);
    }
    this.adapters = Map.copyOf(indexed);
  }

  @Override
  public List<PaymentProviderCapabilities> listAllCapabilities() {
    return adapters.values().stream()
        .map(PaymentProviderPort::capabilities)
        .sorted(Comparator.comparing(c -> c.providerCode().value()))
        .toList();
  }

  @Override
  public Optional<PaymentProviderPort> selectEnabledCapableProvider(
      ProviderCode preferredCodeOrNull, String currency, boolean requireExplicitCancel) {
    if (preferredCodeOrNull != null) {
      return Optional.ofNullable(adapters.get(preferredCodeOrNull))
          .filter(adapter -> matches(adapter.capabilities(), currency, requireExplicitCancel));
    }
    return adapters.values().stream()
        .filter(adapter -> matches(adapter.capabilities(), currency, requireExplicitCancel))
        .sorted(Comparator.comparing(a -> a.capabilities().providerCode().value()))
        .findFirst();
  }

  @Override
  public Optional<PaymentProviderPort> findRegisteredForReconciliation(ProviderCode providerCode) {
    Objects.requireNonNull(providerCode, "providerCode required");
    return Optional.ofNullable(adapters.get(providerCode));
  }

  private static boolean matches(
      PaymentProviderCapabilities caps, String currency, boolean requireExplicitCancel) {
    if (!caps.enabled()) {
      return false;
    }
    if (!caps.supportsCurrency(currency)) {
      return false;
    }
    return !requireExplicitCancel || caps.supportsExplicitCancel();
  }
}
