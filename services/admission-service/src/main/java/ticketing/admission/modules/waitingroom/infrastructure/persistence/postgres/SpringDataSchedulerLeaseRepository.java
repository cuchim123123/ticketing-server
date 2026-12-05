package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataSchedulerLeaseRepository
    extends JpaRepository<SchedulerLeaseJpaEntity, String> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT l FROM SchedulerLeaseJpaEntity l WHERE l.leaseKey = :leaseKey")
  Optional<SchedulerLeaseJpaEntity> findByLeaseKeyForUpdate(@Param("leaseKey") String leaseKey);
}
