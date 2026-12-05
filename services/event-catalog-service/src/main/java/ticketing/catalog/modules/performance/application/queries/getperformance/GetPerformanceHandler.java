package ticketing.catalog.modules.performance.application.queries.getperformance;

import java.util.Objects;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.models.PerformanceView;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceReadPort;

public final class GetPerformanceHandler {
  private final PerformanceReadPort performanceReadPort;

  public GetPerformanceHandler(PerformanceReadPort performanceReadPort) {
    this.performanceReadPort =
        Objects.requireNonNull(performanceReadPort, "performanceReadPort required");
  }

  public GetPerformanceResult handle(GetPerformanceQuery query) {
    Objects.requireNonNull(query, "query required");
    PerformanceView view =
        performanceReadPort
            .findViewById(query.performanceId())
            .filter(
                p ->
                    query.includeUnpublished()
                        || "PUBLISHED".equals(p.status())
                        || "COMPLETED".equals(p.status())
                        || "CANCELLED".equals(p.status()))
            .orElseThrow(
                () ->
                    new PerformanceNotFoundException(
                        "Performance not found: " + query.performanceId()));
    return new GetPerformanceResult(view);
  }
}
