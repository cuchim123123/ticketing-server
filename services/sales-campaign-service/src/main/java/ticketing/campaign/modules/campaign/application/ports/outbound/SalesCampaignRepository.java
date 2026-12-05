package ticketing.campaign.modules.campaign.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;

public interface SalesCampaignRepository {
  Optional<SalesCampaign> findById(CampaignId id);

  Optional<SalesCampaign> findByIdForUpdate(CampaignId id);

  Optional<SalesCampaign> findByOfferId(OfferId offerId);

  List<SalesCampaign> findByEventId(UUID eventId);

  SalesCampaign save(SalesCampaign campaign);
}
