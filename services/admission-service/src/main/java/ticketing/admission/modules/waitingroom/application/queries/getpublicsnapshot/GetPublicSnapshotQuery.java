package ticketing.admission.modules.waitingroom.application.queries.getpublicsnapshot;

import java.util.Objects;
import java.util.UUID;

public record GetPublicSnapshotQuery(UUID campaignId) {
  public GetPublicSnapshotQuery {
    Objects.requireNonNull(campaignId, "campaignId required");
  }
}
