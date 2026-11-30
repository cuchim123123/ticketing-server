package ticketing.campaign.modules.campaign.application.models;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

public record SalesCampaignView(
    UUID campaignId,
    UUID eventId,
    String name,
    String visibility,
    Set<UUID> eligibleCustomerGroupIds,
    Instant startsAt,
    Instant endsAt,
    String admissionMode,
    String queueOrderPolicy,
    Instant prequeueOpensAt,
    int permitTtlSeconds,
    int customerLimit,
    String status,
    long revision,
    long version,
    Instant createdAt,
    Instant updatedAt,
    List<CampaignOfferView> offers) {
  public SalesCampaignView {
    eligibleCustomerGroupIds =
        eligibleCustomerGroupIds == null ? null : Set.copyOf(eligibleCustomerGroupIds);
    offers = List.copyOf(offers);
  }
}
