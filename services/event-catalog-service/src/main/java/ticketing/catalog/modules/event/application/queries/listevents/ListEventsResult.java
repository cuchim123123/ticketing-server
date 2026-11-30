package ticketing.catalog.modules.event.application.queries.listevents;

import java.util.List;
import ticketing.catalog.modules.event.application.models.EventSummary;

public record ListEventsResult(List<EventSummary> events) {
  public ListEventsResult {
    events = List.copyOf(events);
  }
}
