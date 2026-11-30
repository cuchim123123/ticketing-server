package ticketing.catalog.modules.venue.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record VenueId(UUID value) {
  public VenueId {
    Objects.requireNonNull(value, "venueId must not be null");
  }
}
