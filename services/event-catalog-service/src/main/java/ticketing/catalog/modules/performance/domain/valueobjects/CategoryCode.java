package ticketing.catalog.modules.performance.domain.valueobjects;

import java.util.Locale;
import java.util.regex.Pattern;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;

public record CategoryCode(String value) {
  private static final Pattern PATTERN = Pattern.compile("^[A-Z0-9][A-Z0-9_-]{0,63}$");

  public CategoryCode {
    if (value == null || value.isBlank()) {
      throw new PerformanceDomainException("Category code must not be blank");
    }
    String normalized = value.trim().toUpperCase(Locale.ROOT);
    if (!PATTERN.matcher(normalized).matches()) {
      throw new PerformanceDomainException("Invalid category code: " + value);
    }
    value = normalized;
  }

  public static CategoryCode of(String raw) {
    return new CategoryCode(raw);
  }
}
