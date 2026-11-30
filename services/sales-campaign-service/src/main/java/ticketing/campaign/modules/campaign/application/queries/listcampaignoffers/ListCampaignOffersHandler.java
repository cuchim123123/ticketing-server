package ticketing.campaign.modules.campaign.application.queries.listcampaignoffers;

import java.util.List;
import java.util.Objects;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignReadPort;

public final class ListCampaignOffersHandler {
  private final CampaignReadPort readPort;

  public ListCampaignOffersHandler(CampaignReadPort readPort) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
  }

  public ListCampaignOffersResult handle(ListCampaignOffersQuery query) {
    Objects.requireNonNull(query, "query required");
    List<CampaignOfferView> offers =
        readPort
            .findVisibleOffersByCampaignId(
                query.campaignId(), query.isOrganizerAdmin(), query.callerGroupIds())
            .orElseThrow(
                () -> new CampaignNotFoundException("Campaign not found: " + query.campaignId()));
    return new ListCampaignOffersResult(offers);
  }
}
