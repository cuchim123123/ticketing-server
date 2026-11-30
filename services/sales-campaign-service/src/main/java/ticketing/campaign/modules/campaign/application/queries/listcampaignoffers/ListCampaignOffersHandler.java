package ticketing.campaign.modules.campaign.application.queries.listcampaignoffers;

import java.util.Objects;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.ports.outbound.SalesCampaignRepository;
import ticketing.campaign.modules.campaign.domain.aggregates.SalesCampaign;
import ticketing.campaign.modules.campaign.domain.valueobjects.CampaignId;

public final class ListCampaignOffersHandler {
  private final SalesCampaignRepository repository;

  public ListCampaignOffersHandler(SalesCampaignRepository repository) {
    this.repository = Objects.requireNonNull(repository, "repository required");
  }

  public ListCampaignOffersResult handle(ListCampaignOffersQuery query) {
    Objects.requireNonNull(query, "query required");
    CampaignId id = new CampaignId(query.campaignId());
    SalesCampaign campaign =
        repository
            .findById(id)
            .filter(
                c ->
                    c.eligibilityPolicy()
                        .isVisibleTo(query.isOrganizerAdmin(), query.callerGroupIds()))
            .orElseThrow(() -> new CampaignNotFoundException("Campaign not found: " + id.value()));
    var offers =
        campaign.offers().stream()
            .map(
                o ->
                    new CampaignOfferView(
                        o.id().value(),
                        campaign.id().value(),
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
    return new ListCampaignOffersResult(offers);
  }
}
