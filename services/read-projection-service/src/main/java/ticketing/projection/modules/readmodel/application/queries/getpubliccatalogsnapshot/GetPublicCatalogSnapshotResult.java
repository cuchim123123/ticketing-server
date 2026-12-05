package ticketing.projection.modules.readmodel.application.queries.getpubliccatalogsnapshot;

import java.util.List;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.EventListingView;

public record GetPublicCatalogSnapshotResult(
    long activeGeneration,
    String etag,
    List<EventListingView> publicEvents,
    List<CampaignProjectionView> publicCampaigns) {
  public GetPublicCatalogSnapshotResult {
    publicEvents = List.copyOf(publicEvents);
    publicCampaigns = List.copyOf(publicCampaigns);
  }
}
