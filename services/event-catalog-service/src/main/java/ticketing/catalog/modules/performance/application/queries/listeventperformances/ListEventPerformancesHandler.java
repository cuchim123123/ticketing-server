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
    return new ListEventPerformancesResult(performanceReadPort.listViewsByEventId(query.eventId()));
  }
}
