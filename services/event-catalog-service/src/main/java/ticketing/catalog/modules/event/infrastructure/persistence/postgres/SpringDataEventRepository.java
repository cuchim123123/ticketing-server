package ticketing.catalog.modules.event.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataEventRepository extends JpaRepository<EventJpaEntity, UUID> {
  boolean existsBySlug(String slug);

  boolean existsBySlugAndIdNot(String slug, UUID id);

  List<EventJpaEntity> findByStatusOrderByCreatedAtDesc(String status);

  List<EventJpaEntity> findAllByOrderByCreatedAtDesc();
}
