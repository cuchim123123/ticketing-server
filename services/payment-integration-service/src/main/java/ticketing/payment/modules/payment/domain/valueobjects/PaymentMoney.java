package ticketing.payment.modules.payment.domain.valueobjects;

import java.util.Locale;
import java.util.regex.Pattern;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;

public record PaymentMoney(long amountMinorUnits, String currency) {
  private static final Pattern ISO_CURRENCY = Pattern.compile("^[A-Z]{3}$");

  public PaymentMoney {
    if (amountMinorUnits <= 0) {
      throw new PaymentDomainException("Payment amount in minor units must be strictly positive");
    }
    if (currency == null || currency.isBlank()) {
      throw new PaymentDomainException("Currency is required");
    }
    String normalized = currency.trim().toUpperCase(Locale.ROOT);
    if (!ISO_CURRENCY.matcher(normalized).matches()) {
      throw new PaymentDomainException("Invalid ISO-4217 currency: " + currency);
    }
    currency = normalized;
  }
}
