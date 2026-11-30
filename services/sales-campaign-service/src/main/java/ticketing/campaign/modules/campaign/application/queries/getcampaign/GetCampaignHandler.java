package ticketing.campaign.modules.campaign.application.queries.getcampaign;

import java.util.Objects;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.application.models.SalesCampaignView;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignReadPort;

public final class GetCampaignHandler {
  private final CampaignReadPort readPort;

  public GetCampaignHandler(CampaignReadPort readPort) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
  }

  public GetCampaignResult handle(GetCampaignQuery query) {
    Objects.requireNonNull(query, "query required");
    SalesCampaignView campaign =
        readPort
            .findVisibleCampaignById(
                query.campaignId(), query.isOrganizerAdmin(), query.callerGroupIds())
            .orElseThrow(
                () -> new CampaignNotFoundException("Campaign not found: " + query.campaignId()));
    return new GetCampaignResult(campaign);
  }
}
