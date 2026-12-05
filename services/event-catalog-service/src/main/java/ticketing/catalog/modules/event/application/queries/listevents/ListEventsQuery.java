package ticketing.catalog.modules.event.application.queries.listevents;

public record ListEventsQuery(String statusFilter, boolean includeUnpublished) {
  public ListEventsQuery(String statusFilter) {
    this(statusFilter, true);
  }
}
