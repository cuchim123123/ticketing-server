package ticketing.catalog.modules.event.application.queries.getevent;

import java.util.UUID;

public record GetEventQuery(UUID eventId, boolean includeUnpublished) {
  public GetEventQuery(UUID eventId) {
    this(eventId, true);
  }
}
