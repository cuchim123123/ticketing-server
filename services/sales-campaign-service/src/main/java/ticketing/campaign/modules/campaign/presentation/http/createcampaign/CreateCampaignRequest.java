package ticketing.campaign.modules.campaign.presentation.http.createcampaign;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record CreateCampaignRequest(
    @NotBlank @Size(max = 200) String name,
    String visibility,
    Set<UUID> eligibleCustomerGroupIds,
    @NotNull Instant startsAt,
    @NotNull Instant endsAt,
    @NotBlank String admissionMode,
    String queueOrderPolicy,
    Instant prequeueOpensAt,
    Integer permitTtlSeconds,
    @Positive int customerLimit) {
  public CreateCampaignRequest {
    eligibleCustomerGroupIds =
        eligibleCustomerGroupIds == null ? Set.of() : Set.copyOf(eligibleCustomerGroupIds);
  }
}
