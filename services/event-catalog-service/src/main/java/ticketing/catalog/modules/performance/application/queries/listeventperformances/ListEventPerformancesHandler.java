package ticketing.catalog.modules.performance.application.queries.listeventperformances;

import java.util.Objects;
import ticketing.catalog.modules.performance.application.models.PerformanceView;
import ticketing.catalog.modules.performance.application.models.TicketCategoryView;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogEventId;

public final class ListEventPerformancesHandler {
  private final PerformanceRepository performanceRepository;

  public ListEventPerformancesHandler(PerformanceRepository performanceRepository) {
    this.performanceRepository =
        Objects.requireNonNull(performanceRepository, "performanceRepository required");
  }

  public ListEventPerformancesResult handle(ListEventPerformancesQuery query) {
    Objects.requireNonNull(query, "query required");
    var views =
        performanceRepository.findByEventId(new CatalogEventId(query.eventId())).stream()
            .map(ListEventPerformancesHandler::toView)
            .toList();
    return new ListEventPerformancesResult(views);
  }

  private static PerformanceView toView(Performance p) {
    var categories =
        p.categories().stream()
            .map(
                c ->
                    new TicketCategoryView(
                        c.id().value(),
                        c.code().value(),
                        c.name(),
                        c.configuredCapacity(),
                        c.status().name(),
                        c.version(),
                        c.createdAt(),
                        c.updatedAt()))
            .toList();
    return new PerformanceView(
        p.id().value(),
        p.eventId().value(),
        p.venueId().value(),
        p.window().startsAt(),
        p.window().endsAt(),
        p.policy().lastSellableAt(),
        p.policy().checkInOpensAt(),
        p.policy().checkInClosesAt(),
        p.policy().cancellationEnabled(),
        p.policy().cancellationDeadline(),
        p.status().name(),
        p.version(),
        p.createdAt(),
        p.updatedAt(),
        categories);
  }
}
