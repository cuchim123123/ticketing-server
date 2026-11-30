package ticketing.catalog.modules.venue.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import ticketing.catalog.modules.venue.domain.aggregates.Venue;
import ticketing.catalog.modules.venue.domain.valueobjects.VenueId;

public interface VenueRepository {
  Optional<Venue> findById(VenueId id);

  List<Venue> findAll();

  Venue save(Venue venue);
}
