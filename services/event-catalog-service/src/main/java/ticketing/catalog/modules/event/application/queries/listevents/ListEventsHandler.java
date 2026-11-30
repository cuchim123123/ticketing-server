package ticketing.catalog.modules.event.application.queries.listevents;

import java.util.Locale;
import java.util.Objects;
import ticketing.catalog.modules.event.application.models.EventSummary;
import ticketing.catalog.modules.event.application.ports.outbound.EventRepository;
import ticketing.catalog.modules.event.domain.exceptions.EventDomainException;
import ticketing.catalog.modules.event.domain.valueobjects.EventStatus;

public final class ListEventsHandler {
  private final EventRepository eventRepository;

  public ListEventsHandler(EventRepository eventRepository) {
    this.eventRepository = Objects.requireNonNull(eventRepository, "eventRepository required");
  }

  public ListEventsResult handle(ListEventsQuery query) {
    Objects.requireNonNull(query, "query required");
    EventStatus status = parseStatus(query.statusFilter());
    var events =
        eventRepository.findAll(status).stream()
            .map(
                e ->
                    new EventSummary(
                        e.id().value(),
                        e.slug().value(),
                        e.title(),
                        e.description(),
                        e.status().name(),
                        e.version(),
                        e.createdAt(),
                        e.updatedAt()))
            .toList();
    return new ListEventsResult(events);
  }

  private static EventStatus parseStatus(String raw) {
    if (raw == null || raw.isBlank()) {
      return null;
    }
    try {
      return EventStatus.valueOf(raw.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      throw new EventDomainException("Invalid event status filter: " + raw);
    }
  }
}
