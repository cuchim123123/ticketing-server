package ticketing.catalog.modules.event.domain.valueobjects;

import java.util.Locale;
import java.util.regex.Pattern;
import ticketing.catalog.modules.event.domain.exceptions.EventDomainException;

public record EventSlug(String value) {
  private static final Pattern SLUG_PATTERN = Pattern.compile("^[a-z0-9]+(?:-[a-z0-9]+)*$");

  public EventSlug {
    if (value == null) {
      throw new EventDomainException("Event slug is required");
    }
    String normalized = value.trim().toLowerCase(Locale.ROOT);
    if (normalized.isEmpty()
        || normalized.length() > 160
        || !SLUG_PATTERN.matcher(normalized).matches()) {
      throw new EventDomainException(
          "Event slug must be lowercase kebab-case up to 160 characters");
    }
    value = normalized;
  }

  public static EventSlug of(String raw) {
    return new EventSlug(raw);
  }
}
