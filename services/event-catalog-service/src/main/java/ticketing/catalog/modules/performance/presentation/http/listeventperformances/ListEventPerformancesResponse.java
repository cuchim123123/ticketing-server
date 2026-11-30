package ticketing.catalog.modules.performance.presentation.http.listeventperformances;

import java.util.List;
import ticketing.catalog.modules.performance.application.models.PerformanceView;

public record ListEventPerformancesResponse(List<PerformanceView> performances) {
  public ListEventPerformancesResponse {
    performances = List.copyOf(performances);
  }
}
