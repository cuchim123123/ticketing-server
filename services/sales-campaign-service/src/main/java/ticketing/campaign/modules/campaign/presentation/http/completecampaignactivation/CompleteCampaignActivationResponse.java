package ticketing.campaign.modules.campaign.presentation.http.completecampaignactivation;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record CompleteCampaignActivationResponse(
    UUID campaignId,
    String status,
    long revision,
    Set<String> acknowledgedParticipants,
    boolean duplicateDelivery,
    Instant updatedAt) {
  public CompleteCampaignActivationResponse {
    acknowledgedParticipants = Set.copyOf(acknowledgedParticipants);
  }
}
