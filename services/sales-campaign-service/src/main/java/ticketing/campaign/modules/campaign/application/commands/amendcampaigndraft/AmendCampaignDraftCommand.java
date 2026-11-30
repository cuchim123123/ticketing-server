package ticketing.campaign.modules.campaign.application.commands.amendcampaigndraft;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record AmendCampaignDraftCommand(
    UUID campaignId,
    String name,
    String visibility,
    Set<UUID> eligibleCustomerGroupIds,
    Instant startsAt,
    Instant endsAt,
    String admissionMode,
    String queueOrderPolicy,
    Instant prequeueOpensAt,
    Integer permitTtlSeconds,
    Integer customerLimit) {
  public AmendCampaignDraftCommand {
    eligibleCustomerGroupIds =
        eligibleCustomerGroupIds == null ? null : Set.copyOf(eligibleCustomerGroupIds);
  }
}
