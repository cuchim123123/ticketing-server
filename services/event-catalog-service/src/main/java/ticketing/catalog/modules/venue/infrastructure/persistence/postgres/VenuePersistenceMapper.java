package ticketing.catalog.modules.venue.infrastructure.persistence.postgres;

import ticketing.catalog.modules.venue.domain.aggregates.Venue;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueId;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueStatus;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueTimezone;

public final class VenuePersistenceMapper {
  public Venue toDomain(VenueJpaEntity row) {
    return Venue.reconstitute(
        new VenueId(row.getId()),
        row.getName(),
        row.getAddress(),
        new VenueTimezone(row.getTimezone()),
        VenueStatus.valueOf(row.getStatus()),
        row.getVersion(),
        row.getCreatedAt(),
        row.getUpdatedAt());
  }

  public VenueJpaEntity toNewEntity(Venue venue) {
    return new VenueJpaEntity(
        venue.id().value(),
        venue.name(),
        venue.address(),
        venue.timezone().value(),
        venue.status().name(),
        venue.version(),
        venue.createdAt(),
        venue.updatedAt());
  }
}
