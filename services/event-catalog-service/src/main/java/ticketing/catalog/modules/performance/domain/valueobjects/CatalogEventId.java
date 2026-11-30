package ticketing.catalog.modules.performance.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record CatalogEventId(UUID value) {
  public CatalogEventId {
    Objects.requireNonNull(value, "eventId must not be null");
  }
}
