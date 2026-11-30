package ticketing.catalog.modules.event.presentation.http.listevents;

import java.util.List;
import ticketing.catalog.modules.event.application.models.EventSummary;

public record ListEventsResponse(List<EventSummary> events) {
  public ListEventsResponse {
    events = List.copyOf(events);
  }
}
