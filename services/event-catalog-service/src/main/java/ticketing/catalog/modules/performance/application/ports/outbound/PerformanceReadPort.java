package ticketing.catalog.modules.performance.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.catalog.modules.performance.application.models.CatalogValidationView;
import ticketing.catalog.modules.performance.application.models.PerformanceView;

public interface PerformanceReadPort {
  Optional<PerformanceView> findViewById(UUID performanceId);

  List<PerformanceView> listViewsByEventId(UUID eventId);

  Optional<CatalogValidationView> validateTarget(UUID performanceId, UUID categoryId);

  default List<PerformanceView> listAllViews() {
    return List.of();
  }
}
