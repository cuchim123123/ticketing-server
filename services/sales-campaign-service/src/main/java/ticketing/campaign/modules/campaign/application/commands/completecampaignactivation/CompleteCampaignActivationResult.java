package ticketing.campaign.modules.campaign.application.commands.completecampaignactivation;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record CompleteCampaignActivationResult(
    UUID campaignId,
    String status,
    long revision,
    Set<String> acknowledgedParticipants,
    boolean duplicateDelivery,
    Instant updatedAt) {
  public CompleteCampaignActivationResult {
    acknowledgedParticipants = Set.copyOf(acknowledgedParticipants);
  }
}
