package ticketing.campaign.modules.campaign.application.queries.listcampaignoffers;

import java.util.List;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;

public record ListCampaignOffersResult(List<CampaignOfferView> offers) {
  public ListCampaignOffersResult {
    offers = List.copyOf(offers);
  }
}
