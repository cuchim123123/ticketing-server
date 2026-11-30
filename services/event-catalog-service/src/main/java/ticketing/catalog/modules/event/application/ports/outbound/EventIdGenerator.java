package ticketing.catalog.modules.event.application.ports.outbound;

import ticketing.catalog.modules.event.domain.valueobjects.EventId;

public interface EventIdGenerator {
  EventId nextEventId();
}
