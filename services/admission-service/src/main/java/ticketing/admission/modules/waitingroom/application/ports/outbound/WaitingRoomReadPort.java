package ticketing.admission.modules.waitingroom.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.application.models.CustomerQueueStatusView;
import ticketing.admission.modules.waitingroom.application.models.PublicRoomSnapshotView;

public interface WaitingRoomReadPort {
  Optional<PublicRoomSnapshotView> findPublicSnapshot(UUID campaignId, Instant now);

  Optional<CustomerQueueStatusView> findCustomerStatus(
      UUID campaignId, UUID customerId, Instant now);

  default Optional<GrantBindingResolutionView> findGrantBinding(
      UUID grantId, long bindingGeneration) {
    return Optional.empty();
  }

  default List<PublicRoomSnapshotView> listAllPublicSnapshots(Instant now) {
    return List.of();
  }

  record GrantBindingResolutionView(
      UUID grantId,
      UUID campaignId,
      UUID customerId,
      UUID performanceId,
      int laneId,
      long bindingGeneration,
      String bindingStatus,
      String grantStatus,
      Instant expiresAt) {}
}
