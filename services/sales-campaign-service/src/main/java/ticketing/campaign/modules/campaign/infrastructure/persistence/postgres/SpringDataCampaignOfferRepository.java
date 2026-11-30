package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataCampaignOfferRepository
    extends JpaRepository<CampaignOfferJpaEntity, UUID> {
  List<CampaignOfferJpaEntity> findByCampaignIdOrderByCreatedAtAsc(UUID campaignId);

  List<CampaignOfferJpaEntity> findByPerformanceId(UUID performanceId);
}
