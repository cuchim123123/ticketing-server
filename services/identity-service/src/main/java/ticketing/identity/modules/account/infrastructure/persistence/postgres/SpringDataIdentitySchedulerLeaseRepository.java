package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataIdentitySchedulerLeaseRepository
    extends JpaRepository<IdentitySchedulerLeaseJpaEntity, String> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT l FROM IdentitySchedulerLeaseJpaEntity l WHERE l.leaseName = :leaseName")
  Optional<IdentitySchedulerLeaseJpaEntity> findByLeaseNameForUpdate(
      @Param("leaseName") String leaseName);
}
