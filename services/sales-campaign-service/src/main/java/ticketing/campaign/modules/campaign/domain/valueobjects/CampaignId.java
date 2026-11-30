package ticketing.campaign.modules.campaign.domain.valueobjects;

import java.util.Objects;
import java.util.UUID;

public record CampaignId(UUID value) {
  public CampaignId {
    Objects.requireNonNull(value, "campaignId must not be null");
  }
}
