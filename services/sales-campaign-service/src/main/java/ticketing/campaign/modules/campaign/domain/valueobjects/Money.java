package ticketing.campaign.modules.campaign.domain.valueobjects;

import java.util.Locale;
import java.util.regex.Pattern;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;

public record Money(long amountMinorUnits, String currency) {
  private static final Pattern ISO_CURRENCY = Pattern.compile("^[A-Z]{3}$");

  public Money {
    if (amountMinorUnits < 0) {
      throw new CampaignDomainException("Price amount in minor units must be non-negative");
    }
    if (currency == null || currency.isBlank()) {
      throw new CampaignDomainException("ISO-4217 3-letter currency is required");
    }
    String normalized = currency.trim().toUpperCase(Locale.ROOT);
    if (!ISO_CURRENCY.matcher(normalized).matches()) {
      throw new CampaignDomainException("Invalid ISO-4217 currency code: " + currency);
    }
    currency = normalized;
  }
}
