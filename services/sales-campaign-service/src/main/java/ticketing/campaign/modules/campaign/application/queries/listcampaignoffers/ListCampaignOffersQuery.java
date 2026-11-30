package ticketing.campaign.modules.campaign.application.queries.listcampaignoffers;

import java.util.Set;
import java.util.UUID;

public record ListCampaignOffersQuery(
    UUID campaignId, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
  public ListCampaignOffersQuery {
    callerGroupIds = callerGroupIds == null ? Set.of() : Set.copyOf(callerGroupIds);
  }
}
