package ticketing.catalog.modules.venue.application.ports.outbound;

import java.util.List;
import ticketing.catalog.modules.venue.application.models.VenueSummary;

public interface VenueReadPort {
  List<VenueSummary> listAll();
}
