package ticketing.catalog.modules.event.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record EventId(UUID value) {
  public EventId {
    Objects.requireNonNull(value, "eventId must not be null");
  }
}
