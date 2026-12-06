package ticketing.admission.modules.waitingroom.application.ports.outbound;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.AdmissionGrant;
import ticketing.admission.modules.waitingroom.domain.entities.GrantBinding;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;

public interface WaitingRoomRepository {
  Optional<WaitingRoom> findRoom(UUID campaignId);

  Optional<WaitingRoom> findRoomForUpdate(UUID campaignId);

  List<WaitingRoom> findRoomsReadyToFreeze(Instant now);

  List<WaitingRoom> findRoomsReadyToIssue(Instant now);

  WaitingRoom saveRoom(WaitingRoom room);

  void linkRoomPerformances(UUID campaignId, Collection<UUID> performanceIds);

  List<UUID> findCampaignIdsByPerformanceId(UUID performanceId);

  Optional<QueueEntry> findActiveEntry(UUID campaignId, UUID customerId);

  List<QueueEntry> findUnrankedPrequeueEntries(UUID campaignId);

  List<QueueEntry> findWaitingEntriesOrdered(UUID campaignId, int limit);

  long findMaxAssignedRank(UUID campaignId);

  QueueEntry saveEntry(QueueEntry entry);

  void saveAllEntries(List<QueueEntry> entries);

  int revokeActiveEntriesForCampaign(UUID campaignId, Instant now);

  Optional<AdmissionGrant> findGrant(UUID grantId);

  Optional<AdmissionGrant> findGrantForUpdate(UUID grantId);

  long countActiveUnusedGrants(UUID campaignId, Instant now);

  AdmissionGrant saveGrant(AdmissionGrant grant);

  int revokeActiveGrantsForCampaign(UUID campaignId, Instant now);

  int expireGrantsBatch(Instant now, int limit);

  Optional<GrantBinding> findActiveOrRevokingBinding(UUID grantId);

  long findMaxBindingGeneration(UUID grantId);

  GrantBinding saveBinding(GrantBinding binding);

  default void enqueueKafkaEvent(
      UUID aggregateId, long aggregateVersion, String eventType, String payloadJson, Instant now) {}
}
