package ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataTicketingSchedulerLeaseRepository
    extends JpaRepository<TicketingSchedulerLeaseJpaEntity, String> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT l FROM TicketingSchedulerLeaseJpaEntity l WHERE l.leaseName = :leaseName")
  Optional<TicketingSchedulerLeaseJpaEntity> findByLeaseNameForUpdate(
      @Param("leaseName") String leaseName);
}
