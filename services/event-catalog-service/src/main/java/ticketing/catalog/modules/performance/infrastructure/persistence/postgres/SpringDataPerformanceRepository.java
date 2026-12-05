package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataPerformanceRepository extends JpaRepository<PerformanceJpaEntity, UUID> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT p FROM PerformanceJpaEntity p WHERE p.id = :id")
  Optional<PerformanceJpaEntity> findByIdForUpdate(@Param("id") UUID id);

  List<PerformanceJpaEntity> findByEventIdOrderByStartsAtAsc(UUID eventId);

  List<PerformanceJpaEntity> findByVenueIdAndStatusIn(UUID venueId, Collection<String> statuses);

  @Query(
      value = "SELECT COUNT(*) FROM events WHERE id = :eventId AND status <> 'ARCHIVED'",
      nativeQuery = true)
  long countEventById(@Param("eventId") UUID eventId);

  @Query(
      value = "SELECT COUNT(*) FROM venues WHERE id = :venueId AND status = 'ACTIVE'",
      nativeQuery = true)
  long countVenueById(@Param("venueId") UUID venueId);
}
