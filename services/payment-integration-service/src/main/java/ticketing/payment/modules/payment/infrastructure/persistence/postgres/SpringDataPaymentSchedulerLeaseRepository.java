package ticketing.payment.modules.payment.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataPaymentSchedulerLeaseRepository
    extends JpaRepository<PaymentSchedulerLeaseJpaEntity, String> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT l FROM PaymentSchedulerLeaseJpaEntity l WHERE l.leaseName = :leaseName")
  Optional<PaymentSchedulerLeaseJpaEntity> findByLeaseNameForUpdate(
      @Param("leaseName") String leaseName);
}
