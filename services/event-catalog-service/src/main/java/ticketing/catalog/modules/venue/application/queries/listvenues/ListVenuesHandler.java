package ticketing.catalog.modules.venue.application.queries.listvenues;

import java.util.Objects;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueReadPort;

public final class ListVenuesHandler {
  private final VenueReadPort venues;

  public ListVenuesHandler(VenueReadPort venues) {
    this.venues = Objects.requireNonNull(venues, "venues must not be null");
  }

  public ListVenuesResult handle(ListVenuesQuery query) {
    Objects.requireNonNull(query, "query must not be null");
    return new ListVenuesResult(venues.listAll());
  }
}
