package ticketing.catalog.modules.venue.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import ticketing.catalog.modules.venue.domain.exceptions.VenueDomainException;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueTimezone;

final class VenueDomainTest {
  @Test
  void acceptsValidIanaTimezoneAndRejectsInvalidZone() {
    assertEquals("Asia/Ho_Chi_Minh", VenueTimezone.of("Asia/Ho_Chi_Minh").value());
    assertThrows(VenueDomainException.class, () -> VenueTimezone.of("Mars/Olympus"));
  }
}
