package ticketing.payment.modules.payment.domain.valueobjects;

import java.util.Locale;
import java.util.regex.Pattern;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;

public record ProviderCode(String value) {
  private static final Pattern PATTERN = Pattern.compile("^[a-z0-9][a-z0-9_-]{1,31}$");

  public ProviderCode {
    if (value == null || value.isBlank()) {
      throw new PaymentDomainException("providerCode is required");
    }
    String normalized = value.trim().toLowerCase(Locale.ROOT);
    if (!PATTERN.matcher(normalized).matches()) {
      throw new PaymentDomainException("Invalid providerCode: " + value);
    }
    value = normalized;
  }

  public static ProviderCode of(String raw) {
    return new ProviderCode(raw);
  }
}
