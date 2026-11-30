package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SpringDataCampaignInboxRepository
    extends JpaRepository<CampaignInboxJpaEntity, UUID> {}
