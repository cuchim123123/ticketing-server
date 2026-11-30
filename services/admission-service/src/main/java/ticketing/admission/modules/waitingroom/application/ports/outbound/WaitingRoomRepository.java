package ticketing.admission.modules.waitingroom.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.AdmissionGrant;
import ticketing.admission.modules.waitingroom.domain.entities.GrantBinding;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;

public interface WaitingRoomRepository {
  Optional<WaitingRoom> findRoom(UUID campaignId);

  WaitingRoom saveRoom(WaitingRoom room);

  Optional<QueueEntry> findActiveEntry(UUID campaignId, UUID customerId);

  List<QueueEntry> findUnrankedPrequeueEntries(UUID campaignId);

  List<QueueEntry> findWaitingEntriesOrdered(UUID campaignId, int limit);

  long findMaxAssignedRank(UUID campaignId);

  QueueEntry saveEntry(QueueEntry entry);

  void saveAllEntries(List<QueueEntry> entries);

  Optional<AdmissionGrant> findGrant(UUID grantId);

  long countActiveUnusedGrants(UUID campaignId, Instant now);

  AdmissionGrant saveGrant(AdmissionGrant grant);

  Optional<GrantBinding> findActiveOrRevokingBinding(UUID grantId);

  long findMaxBindingGeneration(UUID grantId);

  GrantBinding saveBinding(GrantBinding binding);
}
