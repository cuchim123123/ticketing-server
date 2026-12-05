package ticketing.projection.modules.readmodel.application.queries.getpubliccatalogsnapshot;

import java.util.List;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.EventListingView;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;

public final class GetPublicCatalogSnapshotHandler {
  private final ProjectionStorePort store;
  private final PublicSnapshotStorePort snapshotStore;

  public GetPublicCatalogSnapshotHandler(
      ProjectionStorePort store, PublicSnapshotStorePort snapshotStore) {
    this.store = Objects.requireNonNull(store, "store required");
    this.snapshotStore = Objects.requireNonNull(snapshotStore, "snapshotStore required");
  }

  public GetPublicCatalogSnapshotResult handle(GetPublicCatalogSnapshotQuery query) {
    Objects.requireNonNull(query, "query required");
    long gen = store.activeGeneration();
    List<EventListingView> events = store.listPublicEvents(gen);
    List<CampaignProjectionView> campaigns = store.listPublicCampaigns(gen);
    long fingerprint = computeFingerprint(gen, events, campaigns);
    String snapshotEtag =
        snapshotStore
            .findSnapshot("catalog:public")
            .filter(doc -> !doc.purged() && doc.generation() == gen)
            .map(doc -> doc.etag())
            .orElse(null);
    String etag =
        "\"gen-"
            + gen
            + "-"
            + Long.toHexString(fingerprint)
            + (snapshotEtag != null ? "-s" : "")
            + "\"";
    return new GetPublicCatalogSnapshotResult(gen, etag, events, campaigns);
  }

  private static long computeFingerprint(
      long gen, List<EventListingView> events, List<CampaignProjectionView> campaigns) {
    long h = 1469598103934665603L ^ gen;
    for (EventListingView e : events) {
      h = (h ^ e.eventId().hashCode()) * 1099511628211L;
      h = (h ^ e.sourceVersion()) * 1099511628211L;
    }
    for (CampaignProjectionView c : campaigns) {
      h = (h ^ c.campaignId().hashCode()) * 1099511628211L;
      h = (h ^ c.revision()) * 1099511628211L;
    }
    return h;
  }
}
