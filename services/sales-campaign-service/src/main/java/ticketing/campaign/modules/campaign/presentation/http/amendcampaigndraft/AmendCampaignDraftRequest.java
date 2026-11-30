package ticketing.campaign.modules.campaign.presentation.http.amendcampaigndraft;

import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record AmendCampaignDraftRequest(
    @Size(max = 200) String name,
    String visibility,
    Set<UUID> eligibleCustomerGroupIds,
    Instant startsAt,
    Instant endsAt,
    String admissionMode,
    String queueOrderPolicy,
    Instant prequeueOpensAt,
    Integer permitTtlSeconds,
    @Positive Integer customerLimit) {
  public AmendCampaignDraftRequest {
    eligibleCustomerGroupIds =
        eligibleCustomerGroupIds == null ? null : Set.copyOf(eligibleCustomerGroupIds);
  }
}
