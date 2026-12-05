package ticketing.catalog.modules.event.application.queries.listevents;

import java.util.Locale;
import java.util.Objects;
import ticketing.catalog.modules.event.application.ports.outbound.EventReadPort;
import ticketing.catalog.modules.event.domain.exceptions.EventDomainException;
import ticketing.catalog.modules.event.domain.valueobjects.EventStatus;

public final class ListEventsHandler {
  private final EventReadPort eventReadPort;

  public ListEventsHandler(EventReadPort eventReadPort) {
    this.eventReadPort = Objects.requireNonNull(eventReadPort, "eventReadPort required");
  }

  public ListEventsResult handle(ListEventsQuery query) {
    Objects.requireNonNull(query, "query required");
    EventStatus status = parseStatus(query.statusFilter());
    if (!query.includeUnpublished()) {
      if (status != null && status != EventStatus.PUBLISHED) {
        return new ListEventsResult(java.util.List.of());
      }
      return new ListEventsResult(eventReadPort.listSummaries(EventStatus.PUBLISHED.name()));
    }
    return new ListEventsResult(eventReadPort.listSummaries(status == null ? null : status.name()));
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
