package ticketing.catalog.modules.event.infrastructure.persistence.postgres;

import java.util.UUID;
import ticketing.catalog.modules.event.application.ports.outbound.EventIdGenerator;
import ticketing.catalog.modules.event.domain.valueobjects.EventId;

public final class EventUuidGenerator implements EventIdGenerator {
  @Override
  public EventId nextEventId() {
    return new EventId(UUID.randomUUID());
  }
}
