package ticketing.projection.modules.readmodel.application.queries.getpubliccatalogsnapshot;

import java.util.Objects;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;

public final class GetPublicCatalogSnapshotHandler {
  private final ProjectionStorePort store;

  public GetPublicCatalogSnapshotHandler(ProjectionStorePort store) {
    this.store = Objects.requireNonNull(store, "store required");
  }

  public GetPublicCatalogSnapshotResult handle(GetPublicCatalogSnapshotQuery query) {
    Objects.requireNonNull(query, "query required");
    long gen = store.activeGeneration();
    return new GetPublicCatalogSnapshotResult(
        gen, store.listPublicEvents(gen), store.listPublicCampaigns(gen));
  }
}
