package ticketing.catalog.modules.venue.presentation.http.listvenues;

import java.util.List;
import ticketing.catalog.modules.venue.application.models.VenueSummary;

public record ListVenuesResponse(List<VenueSummary> venues) {
  public ListVenuesResponse {
    venues = List.copyOf(venues);
  }
}
