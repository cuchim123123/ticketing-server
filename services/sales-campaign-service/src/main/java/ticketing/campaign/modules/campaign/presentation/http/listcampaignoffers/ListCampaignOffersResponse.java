package ticketing.campaign.modules.campaign.presentation.http.listcampaignoffers;

import java.util.List;
import ticketing.campaign.modules.campaign.application.models.CampaignOfferView;

public record ListCampaignOffersResponse(List<CampaignOfferView> offers) {
  public ListCampaignOffersResponse {
    offers = List.copyOf(offers);
  }
}
