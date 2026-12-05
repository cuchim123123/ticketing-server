package ticketing.catalog.modules.performance.application.queries.getperformance;

import java.util.UUID;

public record GetPerformanceQuery(UUID performanceId, boolean includeUnpublished) {
  public GetPerformanceQuery(UUID performanceId) {
    this(performanceId, true);
  }
}
