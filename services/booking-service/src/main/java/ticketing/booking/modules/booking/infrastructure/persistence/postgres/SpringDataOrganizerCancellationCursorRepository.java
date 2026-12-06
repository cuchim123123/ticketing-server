package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataOrganizerCancellationCursorRepository
    extends JpaRepository<OrganizerCancellationCursorJpaEntity, UUID> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT c FROM OrganizerCancellationCursorJpaEntity c WHERE c.performanceId = :perfId")
  Optional<OrganizerCancellationCursorJpaEntity> findByPerformanceIdForUpdate(
      @Param("perfId") UUID performanceId);
}
