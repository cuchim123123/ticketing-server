package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.application.models.CustomerQueueStatusView;
import ticketing.admission.modules.waitingroom.application.models.PublicRoomSnapshotView;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;

public final class JpaWaitingRoomReadDao implements WaitingRoomReadPort {
  private static final List<String> ACTIVE_ENTRY_STATUSES = List.of("WAITING", "GRANTED");
  private static final List<String> ACTIVE_BINDING_STATUSES =
      List.of("PREPARING", "INSTALLED", "ACTIVE", "REVOKING");

  private final SpringDataWaitingRoomRepository roomRepository;
  private final SpringDataQueueEntryRepository entryRepository;
  private final SpringDataAdmissionGrantRepository grantRepository;
  private final SpringDataGrantBindingRepository bindingRepository;

  public JpaWaitingRoomReadDao(
      SpringDataWaitingRoomRepository roomRepository,
      SpringDataQueueEntryRepository entryRepository,
      SpringDataAdmissionGrantRepository grantRepository,
      SpringDataGrantBindingRepository bindingRepository) {
    this.roomRepository = Objects.requireNonNull(roomRepository, "roomRepository required");
    this.entryRepository = Objects.requireNonNull(entryRepository, "entryRepository required");
    this.grantRepository = Objects.requireNonNull(grantRepository, "grantRepository required");
    this.bindingRepository =
        Objects.requireNonNull(bindingRepository, "bindingRepository required");
  }

  @Override
  public Optional<PublicRoomSnapshotView> findPublicSnapshot(UUID campaignId, Instant now) {
    return roomRepository
        .findById(campaignId)
        .map(
            room -> {
              long waiting = entryRepository.countByCampaignIdAndStatus(campaignId, "WAITING");
              long grants =
                  grantRepository.countByCampaignIdAndStatusAndExpiresAtAfter(
                      campaignId, "ISSUED", now);
              return new PublicRoomSnapshotView(
                  room.getCampaignId(),
                  room.getStatus(),
                  room.isCohortFrozen(),
                  waiting,
                  grants,
                  room.getServedPosition(),
                  room.getSalesStartsAt(),
                  room.getSalesEndsAt());
            });
  }

  @Override
  public Optional<CustomerQueueStatusView> findCustomerStatus(
      UUID campaignId, UUID customerId, Instant now) {
    return entryRepository
        .findFirstByCampaignIdAndCustomerIdAndStatusIn(
            campaignId, customerId, ACTIVE_ENTRY_STATUSES)
        .map(
            entry -> {
              long ahead =
                  entry.getAssignedRank() == null
                      ? entryRepository.countByCampaignIdAndStatus(campaignId, "WAITING")
                      : entryRepository.countByCampaignIdAndStatusAndAssignedRankLessThan(
                          campaignId, "WAITING", entry.getAssignedRank());
              // Adaptive private polling hint (far 25s, near 8s, imminent/granted 2s)
              int pollSec =
                  "GRANTED".equals(entry.getStatus())
                      ? 2
                      : (ahead > 5000 ? 25 : (ahead > 200 ? 8 : 3));
              AdmissionGrantJpaEntity grant =
                  grantRepository
                      .findFirstByQueueEntryIdOrderByIssuedAtDesc(entry.getId())
                      .orElse(null);
              GrantBindingJpaEntity binding =
                  grant == null
                      ? null
                      : bindingRepository
                          .findFirstByGrantIdAndStatusIn(grant.getId(), ACTIVE_BINDING_STATUSES)
                          .orElse(null);
              return new CustomerQueueStatusView(
                  entry.getId(),
                  entry.getCampaignId(),
                  entry.getStatus(),
                  entry.getAssignedRank(),
                  ahead,
                  pollSec,
                  grant == null ? null : grant.getId(),
                  grant == null ? null : grant.getExpiresAt(),
                  binding == null ? null : binding.getPerformanceId(),
                  binding == null ? null : binding.getLaneId(),
                  binding == null ? null : binding.getBindingGeneration(),
                  binding == null ? null : binding.getStatus(),
                  binding == null ? null : binding.getSignedEvidence());
            });
  }
}
