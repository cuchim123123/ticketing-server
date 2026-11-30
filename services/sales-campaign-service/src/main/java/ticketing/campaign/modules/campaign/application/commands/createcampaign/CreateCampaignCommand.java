package ticketing.campaign.modules.campaign.application.commands.createcampaign;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record CreateCampaignCommand(
    UUID eventId,
    String name,
    String visibility,
    Set<UUID> eligibleCustomerGroupIds,
    Instant startsAt,
    Instant endsAt,
    String admissionMode,
    String queueOrderPolicy,
    Instant prequeueOpensAt,
    Integer permitTtlSeconds,
    int customerLimit) {
  public CreateCampaignCommand {
    eligibleCustomerGroupIds =
        eligibleCustomerGroupIds == null ? Set.of() : Set.copyOf(eligibleCustomerGroupIds);
  }
}
