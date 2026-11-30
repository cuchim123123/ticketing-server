package ticketing.campaign.modules.campaign.infrastructure.persistence.postgres;

import java.util.UUID;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignIdGenerator;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;
import ticketing.campaign.modules.campaign.domain.valueobjects.OfferId;

public final class CampaignUuidGenerator implements CampaignIdGenerator {
  @Override
  public CampaignId nextCampaignId() {
    return new CampaignId(UUID.randomUUID());
  }

  @Override
  public OfferId nextOfferId() {
    return new OfferId(UUID.randomUUID());
  }

  @Override
  public UUID nextMessageId() {
    return UUID.randomUUID();
  }
}
