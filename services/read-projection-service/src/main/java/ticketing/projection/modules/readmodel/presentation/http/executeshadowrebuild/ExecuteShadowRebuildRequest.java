package ticketing.projection.modules.readmodel.presentation.http.executeshadowrebuild;

import java.util.List;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.EventListingView;

public record ExecuteShadowRebuildRequest(
    List<EventListingView> baselineEvents,
    List<CampaignProjectionView> baselineCampaigns,
    List<CampaignProjectionView> concurrentDeltaCampaigns) {
  public ExecuteShadowRebuildRequest {
    baselineEvents = baselineEvents == null ? List.of() : List.copyOf(baselineEvents);
    baselineCampaigns = baselineCampaigns == null ? List.of() : List.copyOf(baselineCampaigns);
    concurrentDeltaCampaigns =
        concurrentDeltaCampaigns == null ? List.of() : List.copyOf(concurrentDeltaCampaigns);
  }
}
