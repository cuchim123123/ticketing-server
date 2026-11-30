package ticketing.catalog.modules.performance.application.queries.getperformance;

import java.util.Objects;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.models.PerformanceView;
import ticketing.catalog.modules.performance.application.models.TicketCategoryView;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;

public final class GetPerformanceHandler {
  private final PerformanceRepository performanceRepository;

  public GetPerformanceHandler(PerformanceRepository performanceRepository) {
    this.performanceRepository =
        Objects.requireNonNull(performanceRepository, "performanceRepository required");
  }

  public GetPerformanceResult handle(GetPerformanceQuery query) {
    Objects.requireNonNull(query, "query required");
    PerformanceId id = new PerformanceId(query.performanceId());
    Performance p =
        performanceRepository
            .findById(id)
            .orElseThrow(
                () -> new PerformanceNotFoundException("Performance not found: " + id.value()));
    return new GetPerformanceResult(toView(p));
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
