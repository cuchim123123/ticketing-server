package ticketing.catalog.modules.venue.application.queries.listvenues;

import java.util.List;
import ticketing.catalog.modules.venue.application.models.VenueSummary;

public record ListVenuesResult(List<VenueSummary> venues) {
  public ListVenuesResult {
    venues = List.copyOf(venues);
  }
}
