package ticketing.catalog.modules.venue.infrastructure.persistence.postgres;

import java.util.UUID;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueIdGenerator;

public final class VenueUuidGenerator implements VenueIdGenerator {
  @Override
  public UUID nextId() {
    return UUID.randomUUID();
  }
}
