package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataPerformanceGateRepository
    extends JpaRepository<PerformanceGateJpaEntity, UUID> {
  @Lock(LockModeType.PESSIMISTIC_READ)
  @Query("SELECT g FROM PerformanceGateJpaEntity g WHERE g.performanceId = :performanceId")
  Optional<PerformanceGateJpaEntity> findByIdForShare(@Param("performanceId") UUID performanceId);

  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT g FROM PerformanceGateJpaEntity g WHERE g.performanceId = :performanceId")
  Optional<PerformanceGateJpaEntity> findByIdForUpdate(@Param("performanceId") UUID performanceId);
}
