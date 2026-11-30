package ticketing.catalog.modules.performance.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record CatalogVenueId(UUID value) {
  public CatalogVenueId {
    Objects.requireNonNull(value, "venueId must not be null");
  }
}
