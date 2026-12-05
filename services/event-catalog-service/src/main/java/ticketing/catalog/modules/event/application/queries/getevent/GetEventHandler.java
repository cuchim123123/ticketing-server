package ticketing.catalog.modules.event.application.queries.getevent;

import java.util.Objects;
import ticketing.catalog.modules.event.application.exceptions.EventNotFoundException;
import ticketing.catalog.modules.event.application.models.EventSummary;
import ticketing.catalog.modules.event.application.ports.outbound.EventReadPort;

public final class GetEventHandler {
  private final EventReadPort eventReadPort;

  public GetEventHandler(EventReadPort eventReadPort) {
    this.eventReadPort = Objects.requireNonNull(eventReadPort, "eventReadPort required");
  }

  public GetEventResult handle(GetEventQuery query) {
    Objects.requireNonNull(query, "query required");
    EventSummary event =
        eventReadPort
            .findSummaryById(query.eventId())
            .filter(e -> query.includeUnpublished() || "PUBLISHED".equals(e.status()))
            .orElseThrow(() -> new EventNotFoundException("Event not found: " + query.eventId()));
    return new GetEventResult(
        event.eventId(),
        event.slug(),
        event.title(),
        event.description(),
        event.status(),
        event.version(),
        event.createdAt(),
        event.updatedAt());
  }
}
