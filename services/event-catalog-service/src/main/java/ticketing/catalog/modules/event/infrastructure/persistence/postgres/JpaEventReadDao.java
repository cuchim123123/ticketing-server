package ticketing.catalog.modules.event.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.catalog.modules.event.application.models.EventSummary;
import ticketing.catalog.modules.event.application.ports.outbound.EventReadPort;

public final class JpaEventReadDao implements EventReadPort {
  private final SpringDataEventRepository repo;

  public JpaEventReadDao(SpringDataEventRepository repo) {
    this.repo = Objects.requireNonNull(repo, "repo required");
  }

  @Override
  public Optional<EventSummary> findSummaryById(UUID eventId) {
    return repo.findById(eventId).map(JpaEventReadDao::toSummary);
  }

  @Override
  public List<EventSummary> listSummaries(String statusFilter) {
    List<EventJpaEntity> rows =
        statusFilter == null
            ? repo.findAllByOrderByCreatedAtDesc()
            : repo.findByStatusOrderByCreatedAtDesc(statusFilter);
    return rows.stream().map(JpaEventReadDao::toSummary).toList();
  }

  private static EventSummary toSummary(EventJpaEntity e) {
    return new EventSummary(
        e.getId(),
        e.getSlug(),
        e.getTitle(),
        e.getDescription(),
        e.getStatus(),
        e.getVersion(),
        e.getCreatedAt(),
        e.getUpdatedAt());
  }
}
