package ticketing.catalog.modules.venue.application.ports.outbound;

import java.util.UUID;

public interface VenueIdGenerator {
  UUID nextId();
}
