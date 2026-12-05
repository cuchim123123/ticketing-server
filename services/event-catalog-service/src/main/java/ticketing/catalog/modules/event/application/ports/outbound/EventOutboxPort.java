package ticketing.catalog.modules.event.application.ports.outbound;

import java.time.Instant;
import ticketing.catalog.modules.event.domain.aggregates.Event;

public interface EventOutboxPort {
  void recordEventLifecycle(Event event, String eventType, Instant occurredAt);
}
