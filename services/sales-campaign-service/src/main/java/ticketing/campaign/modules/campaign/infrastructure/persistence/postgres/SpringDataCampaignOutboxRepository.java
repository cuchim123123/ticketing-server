package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataCampaignOutboxRepository
    extends JpaRepository<CampaignOutboxJpaEntity, UUID> {
  List<CampaignOutboxJpaEntity> findByAggregateIdOrderByOccurredAtAsc(UUID aggregateId);

  List<CampaignOutboxJpaEntity> findTop25ByStatusOrderByOccurredAtAsc(String status);
}
