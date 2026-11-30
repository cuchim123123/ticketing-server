package ticketing.catalog.modules.performance.application.ports.outbound;

import ticketing.catalog.modules.performance.domain.valueobjects.CatalogEventId;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogVenueId;

public interface CatalogReferenceReader {
  boolean eventExists(CatalogEventId eventId);

  boolean venueExists(CatalogVenueId venueId);
}
