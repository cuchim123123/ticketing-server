package ticketing.catalog.modules.performance.application.queries.listeventperformances;

import java.util.UUID;

public record ListEventPerformancesQuery(UUID eventId, boolean includeUnpublished) {
  public ListEventPerformancesQuery(UUID eventId) {
    this(eventId, true);
  }
}
