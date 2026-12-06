package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataCatalogSchedulerLeaseRepository
    extends JpaRepository<CatalogSchedulerLeaseJpaEntity, String> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT l FROM CatalogSchedulerLeaseJpaEntity l WHERE l.leaseName = :leaseName")
  Optional<CatalogSchedulerLeaseJpaEntity> findByLeaseNameForUpdate(
      @Param("leaseName") String leaseName);
}
