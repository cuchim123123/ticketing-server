package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataCatalogInboxDeadLetterRepository
    extends JpaRepository<CatalogInboxDeadLetterJpaEntity, UUID> {
  List<CatalogInboxDeadLetterJpaEntity> findByGroupKeyOrderByStageOrderAsc(String groupKey);
}
