package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SpringDataCampaignSchedulerLeaseRepository
    extends JpaRepository<CampaignSchedulerLeaseJpaEntity, String> {
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT l FROM CampaignSchedulerLeaseJpaEntity l WHERE l.leaseName = :leaseName")
  Optional<CampaignSchedulerLeaseJpaEntity> findByLeaseNameForUpdate(
      @Param("leaseName") String leaseName);
}
