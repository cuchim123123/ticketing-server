package ticketing.catalog.modules.event.application.queries.getevent;

import java.util.Objects;
import ticketing.catalog.modules.event.application.exceptions.EventNotFoundException;
import ticketing.catalog.modules.event.application.ports.outbound.EventRepository;
import ticketing.catalog.modules.event.domain.aggregates.Event;
import ticketing.catalog.modules.event.domain.valueobjects.EventId;

public final class GetEventHandler {
  private final EventRepository eventRepository;

  public GetEventHandler(EventRepository eventRepository) {
    this.eventRepository = Objects.requireNonNull(eventRepository, "eventRepository required");
  }

  public GetEventResult handle(GetEventQuery query) {
    Objects.requireNonNull(query, "query required");
    EventId eventId = new EventId(query.eventId());
    Event event =
        eventRepository
            .findById(eventId)
            .orElseThrow(() -> new EventNotFoundException("Event not found: " + eventId.value()));
    return new GetEventResult(
        event.id().value(),
        event.slug().value(),
        event.title(),
        event.description(),
        event.status().name(),
        event.version(),
        event.createdAt(),
        event.updatedAt());
  }
}
