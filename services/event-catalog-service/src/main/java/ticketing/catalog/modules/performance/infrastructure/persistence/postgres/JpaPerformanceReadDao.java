package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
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
