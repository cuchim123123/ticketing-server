package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataPerformanceRepository extends JpaRepository<PerformanceJpaEntity, UUID> {
  List<PerformanceJpaEntity> findByEventIdOrderByStartsAtAsc(UUID eventId);

  List<PerformanceJpaEntity> findByVenueIdAndStatusIn(UUID venueId, Collection<String> statuses);

  @Query(value = "SELECT COUNT(*) FROM events WHERE id = :eventId", nativeQuery = true)
  long countEventById(@Param("eventId") UUID eventId);

  @Query(value = "SELECT COUNT(*) FROM venues WHERE id = :venueId", nativeQuery = true)
  long countVenueById(@Param("venueId") UUID venueId);
}
