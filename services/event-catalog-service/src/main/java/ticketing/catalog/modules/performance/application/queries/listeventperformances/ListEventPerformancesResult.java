package ticketing.catalog.modules.performance.application.queries.listeventperformances;

import java.util.List;
import ticketing.catalog.modules.performance.application.models.PerformanceView;

public record ListEventPerformancesResult(List<PerformanceView> performances) {
  public ListEventPerformancesResult {
    performances = List.copyOf(performances);
  }
}
