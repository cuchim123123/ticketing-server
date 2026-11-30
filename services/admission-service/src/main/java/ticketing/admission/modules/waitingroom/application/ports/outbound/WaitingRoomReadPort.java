package ticketing.admission.modules.waitingroom.application.ports.outbound;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.application.models.CustomerQueueStatusView;
import ticketing.admission.modules.waitingroom.application.models.PublicRoomSnapshotView;

public interface WaitingRoomReadPort {
  Optional<PublicRoomSnapshotView> findPublicSnapshot(UUID campaignId, Instant now);

  Optional<CustomerQueueStatusView> findCustomerStatus(
      UUID campaignId, UUID customerId, Instant now);
}
