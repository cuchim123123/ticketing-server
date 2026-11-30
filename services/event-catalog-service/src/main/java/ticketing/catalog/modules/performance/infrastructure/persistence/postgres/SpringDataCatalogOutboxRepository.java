package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataCatalogOutboxRepository
    extends JpaRepository<CatalogOutboxJpaEntity, UUID> {
  List<CatalogOutboxJpaEntity> findByAggregateIdOrderByOccurredAtAsc(UUID aggregateId);

  List<CatalogOutboxJpaEntity> findTop25ByStatusOrderByOccurredAtAsc(String status);
}
