package ticketing.catalog.modules.performance.application.queries.validatecatalogtarget;

import java.util.Objects;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceReadPort;

public final class ValidateCatalogTargetHandler {
  private final PerformanceReadPort readPort;

  public ValidateCatalogTargetHandler(PerformanceReadPort readPort) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
  }

  public ValidateCatalogTargetResult handle(ValidateCatalogTargetQuery query) {
    Objects.requireNonNull(query, "query required");
    return readPort
        .validateTarget(query.performanceId(), query.categoryId())
        .map(ValidateCatalogTargetResult::new)
        .orElseThrow(
            () ->
                new PerformanceNotFoundException(
                    "Catalog target not found: performance="
                        + query.performanceId()
                        + ", category="
                        + query.categoryId()));
  }
}
