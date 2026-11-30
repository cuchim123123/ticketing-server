package ticketing.projection.modules.readmodel.presentation.http.getpubliccatalogsnapshot;

import java.util.List;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.EventListingView;

public record GetPublicCatalogSnapshotResponse(
    long activeGeneration,
    List<EventListingView> publicEvents,
    List<CampaignProjectionView> publicCampaigns) {
  public GetPublicCatalogSnapshotResponse {
    publicEvents = List.copyOf(publicEvents);
    publicCampaigns = List.copyOf(publicCampaigns);
  }
}
