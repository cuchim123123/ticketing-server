package ticketing.campaign.modules.campaign.application.ports.outbound;

import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;

public interface CampaignIdGenerator {
  CampaignId nextCampaignId();

  OfferId nextOfferId();
}
