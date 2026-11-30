package ticketing.admission.modules.waitingroom.application.queries.getmyqueuestatus;

import java.util.Objects;
import java.util.UUID;

public record GetMyQueueStatusQuery(UUID campaignId, UUID customerId) {
  public GetMyQueueStatusQuery {
    Objects.requireNonNull(campaignId, "campaignId required");
    Objects.requireNonNull(customerId, "customerId required");
  }
}
