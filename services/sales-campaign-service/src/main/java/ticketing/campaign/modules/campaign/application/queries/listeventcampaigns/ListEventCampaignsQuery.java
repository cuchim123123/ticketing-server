package ticketing.campaign.modules.campaign.application.queries.listeventcampaigns;

import java.util.Set;
import java.util.UUID;

public record ListEventCampaignsQuery(
    UUID eventId, boolean isOrganizerAdmin, Set<UUID> callerGroupIds) {
  public ListEventCampaignsQuery {
    callerGroupIds = callerGroupIds == null ? Set.of() : Set.copyOf(callerGroupIds);
  }
}
