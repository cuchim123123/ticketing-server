package ticketing.campaign.modules.campaign.presentation.http.activatecampaign;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record ActivateCampaignResponse(
    UUID campaignId,
    String status,
    long revision,
    UUID operationId,
    Set<String> requiredParticipants,
    Instant updatedAt) {
  public ActivateCampaignResponse {
    requiredParticipants = Set.copyOf(requiredParticipants);
  }
}
