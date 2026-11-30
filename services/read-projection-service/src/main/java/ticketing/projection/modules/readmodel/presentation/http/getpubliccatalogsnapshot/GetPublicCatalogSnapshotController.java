package ticketing.projection.modules.readmodel.presentation.http.getpubliccatalogsnapshot;

import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.projection.modules.readmodel.application.queries.getpubliccatalogsnapshot.GetPublicCatalogSnapshotHandler;
import ticketing.projection.modules.readmodel.application.queries.getpubliccatalogsnapshot.GetPublicCatalogSnapshotQuery;

@RestController
public final class GetPublicCatalogSnapshotController {
  private final GetPublicCatalogSnapshotHandler handler;

  public GetPublicCatalogSnapshotController(GetPublicCatalogSnapshotHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/public/catalog-snapshot")
  public ResponseEntity<GetPublicCatalogSnapshotResponse> getSnapshot() {
    var res = handler.handle(new GetPublicCatalogSnapshotQuery());
    return ResponseEntity.ok()
        .eTag("\"gen-" + res.activeGeneration() + "\"")
        .body(
            new GetPublicCatalogSnapshotResponse(
                res.activeGeneration(), res.publicEvents(), res.publicCampaigns()));
  }
}
