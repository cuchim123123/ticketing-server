package ticketing.payment.modules.payment.domain.valueobjects;

import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;

public record PaymentProviderCapabilities(
    ProviderCode providerCode,
    String displayName,
    boolean enabled,
    Set<String> supportedCurrencies,
    boolean supportsIdempotentCreate,
    boolean supportsExplicitCancel,
    boolean supportsPartialRefund,
    boolean supportsSynchronousStatusQuery,
    boolean supportsSignedWebhooks) {

  public PaymentProviderCapabilities {
    Objects.requireNonNull(providerCode, "providerCode required");
    if (displayName == null || displayName.isBlank()) {
      throw new PaymentDomainException("displayName is required");
    }
    supportedCurrencies =
        supportedCurrencies == null
            ? Set.of()
            : Set.copyOf(
                supportedCurrencies.stream().map(c -> c.trim().toUpperCase(Locale.ROOT)).toList());
  }

  public boolean supportsCurrency(String currency) {
    return currency != null
        && supportedCurrencies.contains(currency.trim().toUpperCase(Locale.ROOT));
  }
}
