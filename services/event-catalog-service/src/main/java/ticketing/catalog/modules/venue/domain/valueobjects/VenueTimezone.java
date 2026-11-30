package ticketing.catalog.modules.venue.domain.valueobjects;

import java.time.DateTimeException;
import java.time.ZoneId;
import ticketing.catalog.modules.venue.domain.exceptions.VenueDomainException;

public record VenueTimezone(String value) {
  public VenueTimezone {
    if (value == null || value.isBlank()) {
      throw new VenueDomainException("Venue IANA timezone is required");
    }
    String trimmed = value.trim();
    try {
      ZoneId.of(trimmed);
    } catch (DateTimeException ex) {
      throw new VenueDomainException("Invalid IANA timezone: " + trimmed);
    }
    value = trimmed;
  }

  public ZoneId toZoneId() {
    return ZoneId.of(value);
  }

  public static VenueTimezone of(String raw) {
    return new VenueTimezone(raw);
  }
}
