package ticketing.catalog.modules.venue.application.queries.listvenues;

import java.util.List;
import java.util.Objects;
import ticketing.catalog.modules.venue.application.models.VenueSummary;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueRepository;

public final class ListVenuesHandler {
  private final VenueRepository venues;

  public ListVenuesHandler(VenueRepository venues) {
    this.venues = Objects.requireNonNull(venues, "venues must not be null");
  }

  public ListVenuesResult handle(ListVenuesQuery query) {
    Objects.requireNonNull(query, "query must not be null");
    List<VenueSummary> items =
        venues.findAll().stream()
            .map(
                venue ->
                    new VenueSummary(
                        venue.id().value(),
                        venue.name(),
                        venue.address(),
                        venue.timezone().value(),
                        venue.status().name(),
                        venue.version()))
            .toList();
    return new ListVenuesResult(items);
  }
}
