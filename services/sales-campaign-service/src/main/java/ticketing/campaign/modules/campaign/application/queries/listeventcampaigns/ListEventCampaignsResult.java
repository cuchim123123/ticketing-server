package ticketing.campaign.modules.campaign.application.queries.listeventcampaigns;

import java.util.List;
import ticketing.campaign.modules.campaign.application.models.SalesCampaignView;

public record ListEventCampaignsResult(List<SalesCampaignView> campaigns) {
  public ListEventCampaignsResult {
    campaigns = List.copyOf(campaigns);
  }
}
