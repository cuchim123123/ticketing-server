package ticketing.campaign.modules.campaign.application.commands.deactivateperformanceoffers;

import java.util.Set;
import java.util.UUID;

public record DeactivatePerformanceOffersCommand(
    UUID performanceId, Set<UUID> campaignIds, String reason, UUID messageId, UUID operationId) {
  public DeactivatePerformanceOffersCommand {
    campaignIds = campaignIds == null ? Set.of() : Set.copyOf(campaignIds);
  }
}
