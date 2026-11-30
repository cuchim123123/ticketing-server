package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataTicketCategoryRepository
    extends JpaRepository<TicketCategoryJpaEntity, UUID> {
  List<TicketCategoryJpaEntity> findByPerformanceIdOrderByCreatedAtAsc(UUID performanceId);
}
