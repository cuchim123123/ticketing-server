package ticketing.campaign.modules.campaign.application.queries.getcampaign;

import java.util.Set;
import java.util.UUID;

public record GetCampaignQuery(
    UUID campaignId, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
  public GetCampaignQuery {
    callerGroupIds = callerGroupIds == null ? Set.of() : Set.copyOf(callerGroupIds);
  }
}
