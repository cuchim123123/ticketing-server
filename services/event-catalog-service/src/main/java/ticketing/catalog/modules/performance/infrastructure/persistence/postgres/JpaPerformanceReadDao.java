package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.catalog.modules.performance.application.models.CatalogValidationView;
import ticketing.catalog.modules.performance.application.models.PerformanceView;
import ticketing.catalog.modules.performance.application.models.TicketCategoryView;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceReadPort;

public final class JpaPerformanceReadDao implements PerformanceReadPort {
  private final SpringDataPerformanceRepository performanceRepo;
  private final SpringDataTicketCategoryRepository categoryRepo;

  public JpaPerformanceReadDao(
      SpringDataPerformanceRepository performanceRepo,
      SpringDataTicketCategoryRepository categoryRepo) {
    this.performanceRepo = Objects.requireNonNull(performanceRepo, "performanceRepo required");
    this.categoryRepo = Objects.requireNonNull(categoryRepo, "categoryRepo required");
  }

  @Override
  public Optional<PerformanceView> findViewById(UUID performanceId) {
    return performanceRepo.findById(performanceId).map(this::toView);
  }

  @Override
  public List<PerformanceView> listViewsByEventId(UUID eventId) {
    return performanceRepo.findByEventIdOrderByStartsAtAsc(eventId).stream()
        .map(this::toView)
        .toList();
  }

  @Override
  public List<PerformanceView> listAllViews() {
    return performanceRepo.findAll().stream().map(this::toView).toList();
  }

  @Override
  public Optional<CatalogValidationView> validateTarget(UUID performanceId, UUID categoryId) {
    return performanceRepo
        .findById(performanceId)
        .flatMap(
            perf ->
                categoryRepo
                    .findById(categoryId)
                    .filter(cat -> cat.getPerformanceId().equals(performanceId))
                    .map(
                        cat ->
                            new CatalogValidationView(
                                "PUBLISHED".equals(perf.getStatus())
                                    && "ACTIVE".equals(cat.getStatus()),
                                perf.getEventId(),
                                perf.getId(),
                                cat.getId(),
                                perf.getStatus(),
                                cat.getStatus(),
                                cat.getConfiguredCapacity(),
                                perf.getLastSellableAt(),
                                perf.getCheckInOpensAt(),
                                perf.getCheckInClosesAt(),
                                perf.isCancellationEnabled(),
                                perf.getCancellationDeadline())));
  }

  private PerformanceView toView(PerformanceJpaEntity p) {
    List<TicketCategoryView> categories =
        categoryRepo.findByPerformanceIdOrderByCreatedAtAsc(p.getId()).stream()
            .map(
                c ->
                    new TicketCategoryView(
                        c.getId(),
                        c.getCode(),
                        c.getName(),
                        c.getConfiguredCapacity(),
                        c.getStatus(),
                        c.getVersion(),
                        c.getCreatedAt(),
                        c.getUpdatedAt()))
            .toList();
    return new PerformanceView(
        p.getId(),
        p.getEventId(),
        p.getVenueId(),
        p.getStartsAt(),
        p.getEndsAt(),
        p.getLastSellableAt(),
        p.getCheckInOpensAt(),
        p.getCheckInClosesAt(),
        p.isCancellationEnabled(),
        p.getCancellationDeadline(),
        p.getStatus(),
        p.getVersion(),
        p.getCreatedAt(),
        p.getUpdatedAt(),
        categories);
  }
}
