package ticketing.campaign.modules.campaign.presentation.http.listeventcampaigns;

import java.util.List;
import ticketing.campaign.modules.campaign.application.models.SalesCampaignView;

public record ListEventCampaignsResponse(List<SalesCampaignView> campaigns) {
  public ListEventCampaignsResponse {
    campaigns = List.copyOf(campaigns);
  }
}
