package ticketing.catalog.modules.performance.application.queries.listeventperformances;

import java.util.Objects;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceReadPort;

public final class ListEventPerformancesHandler {
  private final PerformanceReadPort performanceReadPort;

  public ListEventPerformancesHandler(PerformanceReadPort performanceReadPort) {
    this.performanceReadPort =
        Objects.requireNonNull(performanceReadPort, "performanceReadPort required");
  }

  public ListEventPerformancesResult handle(ListEventPerformancesQuery query) {
    Objects.requireNonNull(query, "query required");
    var all = performanceReadPort.listViewsByEventId(query.eventId());
    if (query.includeUnpublished()) {
      return new ListEventPerformancesResult(all);
    }
    return new ListEventPerformancesResult(
        all.stream()
            .filter(
                p ->
                    "PUBLISHED".equals(p.status())
                        || "COMPLETED".equals(p.status())
                        || "CANCELLED".equals(p.status()))
            .toList());
  }
}
