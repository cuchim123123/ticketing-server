package ticketing.campaign.modules.campaign.application.commands.activatecampaign;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record ActivateCampaignResult(
    UUID campaignId,
    String status,
    long revision,
    UUID operationId,
    Set<String> requiredParticipants,
    Instant updatedAt) {
  public ActivateCampaignResult {
    requiredParticipants = Set.copyOf(requiredParticipants);
  }
}
