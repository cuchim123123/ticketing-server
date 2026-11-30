package ticketing.campaign.modules.campaign.application.queries.listeventcampaigns;

import java.util.Objects;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.models.SalesCampaignView;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;

public final class ListEventCampaignsHandler {
  private final SalesCampaignRepository repository;

  public ListEventCampaignsHandler(SalesCampaignRepository repository) {
    this.repository = Objects.requireNonNull(repository, "repository required");
  }

  public ListEventCampaignsResult handle(ListEventCampaignsQuery query) {
    Objects.requireNonNull(query, "query required");
    var visible =
        repository.findByEventId(query.eventId()).stream()
            .filter(
                c ->
                    c.eligibilityPolicy()
                        .isVisibleTo(query.isOrganizerAdmin(), query.callerGroupIds()))
            .map(c -> toCallerView(c, query.isOrganizerAdmin()))
            .toList();
    return new ListEventCampaignsResult(visible);
  }

  private static SalesCampaignView toCallerView(SalesCampaign c, boolean isOrganizerAdmin) {
    var offers =
        c.offers().stream()
            .map(
                o ->
                    new CampaignOfferView(
                        o.id().value(),
                        c.id().value(),
                        o.performanceId(),
                        o.categoryId(),
                        o.price().amountMinorUnits(),
                        o.price().currency(),
                        o.inventorySource().type().name(),
                        o.inventorySource().requestedAllocationQuantity(),
                        o.inventorySource().quantityCap(),
                        o.status().name(),
                        o.version(),
                        o.createdAt(),
                        o.updatedAt()))
            .toList();
    return new SalesCampaignView(
        c.id().value(),
        c.eventId(),
        c.name(),
        c.eligibilityPolicy().visibility().name(),
        isOrganizerAdmin ? c.eligibilityPolicy().eligibleCustomerGroupIds() : null,
        c.window().startsAt(),
        c.window().endsAt(),
        c.admissionPolicy().mode().name(),
        c.admissionPolicy().queueOrderPolicy() == null
            ? null
            : c.admissionPolicy().queueOrderPolicy().name(),
        c.admissionPolicy().prequeueOpensAt(),
        c.admissionPolicy().permitTtlSeconds(),
        c.purchasePolicy().customerLimit(),
        c.status().name(),
        c.revision(),
        c.version(),
        c.createdAt(),
        c.updatedAt(),
        offers);
  }
}
