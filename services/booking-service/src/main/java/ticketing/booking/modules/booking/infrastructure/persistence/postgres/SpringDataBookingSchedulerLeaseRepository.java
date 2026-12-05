package ticketing.booking.modules.booking.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataBookingSchedulerLeaseRepository
    extends JpaRepository<BookingSchedulerLeaseJpaEntity, String> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT l FROM BookingSchedulerLeaseJpaEntity l WHERE l.leaseKey = :leaseKey")
  Optional<BookingSchedulerLeaseJpaEntity> findByLeaseKeyForUpdate(
      @Param("leaseKey") String leaseKey);
}
