package ticketing.catalog.modules.event.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import ticketing.catalog.modules.event.domain.exceptions.EventDomainException;
import ticketing.catalog.modules.event.domain.valueobjects.EventSlug;

final class EventDomainTest {
  @Test
  void normalizesLowercaseSlugAndRejectsInvalidCharacters() {
    assertEquals("summer-fest-2026", EventSlug.of("  Summer-Fest-2026 ").value());
    assertThrows(EventDomainException.class, () -> EventSlug.of("invalid slug!"));
  }
}
