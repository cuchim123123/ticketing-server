package ticketing.admission.modules.waitingroom.presentation.http.getpublicsnapshot;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.admission.modules.waitingroom.application.queries.getpublicsnapshot.GetPublicSnapshotHandler;
import ticketing.admission.modules.waitingroom.application.queries.getpublicsnapshot.GetPublicSnapshotQuery;

@RestController
public final class GetPublicSnapshotController {
  private final GetPublicSnapshotHandler handler;

  public GetPublicSnapshotController(GetPublicSnapshotHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/waiting-rooms/{campaignId}/snapshot")
  public ResponseEntity<GetPublicSnapshotResponse> getSnapshot(
      @PathVariable("campaignId") UUID campaignId) {
    var snap = handler.handle(new GetPublicSnapshotQuery(campaignId)).snapshot();
    return ResponseEntity.ok(
        new GetPublicSnapshotResponse(
            snap.campaignId(),
            snap.status(),
            snap.cohortFrozen(),
            snap.waitingCount(),
            snap.activeGrantsCount(),
            snap.servedPosition(),
            snap.salesStartsAt(),
            snap.salesEndsAt()));
  }
}
