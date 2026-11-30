package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataCampaignBarrierRepository
    extends JpaRepository<CampaignBarrierJpaEntity, CampaignBarrierJpaEntity.BarrierKey> {
  List<CampaignBarrierJpaEntity> findByCampaignIdAndRevision(UUID campaignId, long revision);
}
