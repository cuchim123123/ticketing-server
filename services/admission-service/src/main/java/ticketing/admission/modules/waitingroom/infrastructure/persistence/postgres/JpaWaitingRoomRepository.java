package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.AdmissionGrant;
import ticketing.admission.modules.waitingroom.domain.entities.GrantBinding;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;
import ticketing.admission.modules.waitingroom.domain.valueobjects.BindingStatus;
import ticketing.admission.modules.waitingroom.domain.valueobjects.EntryStatus;
import ticketing.admission.modules.waitingroom.domain.valueobjects.GrantStatus;
import ticketing.admission.modules.waitingroom.domain.valueobjects.QueueOrderPolicy;
import ticketing.admission.modules.waitingroom.domain.valueobjects.RoomStatus;

public final class JpaWaitingRoomRepository implements WaitingRoomRepository {
  private static final List<String> ACTIVE_ENTRY_STATUSES = List.of("WAITING", "GRANTED");
  private static final List<String> ACTIVE_BINDING_STATUSES =
      List.of("PREPARING", "INSTALLED", "ACTIVE", "REVOKING");

  private final SpringDataWaitingRoomRepository roomRepository;
  private final SpringDataQueueEntryRepository entryRepository;
  private final SpringDataAdmissionGrantRepository grantRepository;
  private final SpringDataGrantBindingRepository bindingRepository;

  public JpaWaitingRoomRepository(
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
  public Optional<WaitingRoom> findRoom(UUID campaignId) {
    return roomRepository.findById(campaignId).map(JpaWaitingRoomRepository::toRoom);
  }

  @Override
  public WaitingRoom saveRoom(WaitingRoom room) {
    WaitingRoomJpaEntity existing = roomRepository.findById(room.campaignId()).orElse(null);
    WaitingRoomJpaEntity saved;
    if (existing == null) {
      saved =
          roomRepository.saveAndFlush(
              new WaitingRoomJpaEntity(
                  room.campaignId(),
                  room.queueOrderPolicy().name(),
                  room.prequeueOpensAt(),
                  room.salesStartsAt(),
                  room.salesEndsAt(),
                  room.permitTtlSeconds(),
                  room.status().name(),
                  room.cohortFrozen(),
                  room.freezeSeedHex(),
                  room.frozenAt(),
                  room.servedPosition(),
                  room.effectiveRevision(),
                  room.version(),
                  room.createdAt(),
                  room.updatedAt()));
    } else {
      existing.setStatus(room.status().name());
      existing.setCohortFrozen(room.cohortFrozen());
      existing.setFreezeSeedHex(room.freezeSeedHex());
      existing.setFrozenAt(room.frozenAt());
      existing.setServedPosition(room.servedPosition());
      existing.setUpdatedAt(room.updatedAt());
      saved = roomRepository.saveAndFlush(existing);
    }
    return toRoom(saved);
  }

  @Override
  public Optional<QueueEntry> findActiveEntry(UUID campaignId, UUID customerId) {
    return entryRepository
        .findFirstByCampaignIdAndCustomerIdAndStatusIn(
            campaignId, customerId, ACTIVE_ENTRY_STATUSES)
        .map(JpaWaitingRoomRepository::toEntry);
  }

  @Override
  public List<QueueEntry> findUnrankedPrequeueEntries(UUID campaignId) {
    return entryRepository
        .findByCampaignIdAndPrequeueMemberTrueAndAssignedRankIsNull(campaignId)
        .stream()
        .map(JpaWaitingRoomRepository::toEntry)
        .toList();
  }

  @Override
  public List<QueueEntry> findWaitingEntriesOrdered(UUID campaignId, int limit) {
    return entryRepository
        .findByCampaignIdAndStatusOrderByAssignedRankAscJoinedAtAsc(campaignId, "WAITING")
        .stream()
        .limit(limit)
        .map(JpaWaitingRoomRepository::toEntry)
        .toList();
  }

  @Override
  public long findMaxAssignedRank(UUID campaignId) {
    return entryRepository.findMaxAssignedRank(campaignId);
  }

  @Override
  public QueueEntry saveEntry(QueueEntry entry) {
    QueueEntryJpaEntity existing = entryRepository.findById(entry.id()).orElse(null);
    QueueEntryJpaEntity saved;
    if (existing == null) {
      saved =
          entryRepository.saveAndFlush(
              new QueueEntryJpaEntity(
                  entry.id(),
                  entry.campaignId(),
                  entry.customerId(),
                  entry.status().name(),
                  entry.prequeueMember(),
                  entry.joinedAt(),
                  entry.assignedRank(),
                  entry.version(),
                  entry.updatedAt()));
    } else {
      existing.setStatus(entry.status().name());
      existing.setAssignedRank(entry.assignedRank());
      existing.setUpdatedAt(entry.updatedAt());
      saved = entryRepository.saveAndFlush(existing);
    }
    return toEntry(saved);
  }

  @Override
  public void saveAllEntries(List<QueueEntry> entries) {
    for (QueueEntry entry : entries) {
      saveEntry(entry);
    }
  }

  @Override
  public Optional<AdmissionGrant> findGrant(UUID grantId) {
    return grantRepository.findById(grantId).map(JpaWaitingRoomRepository::toGrant);
  }

  @Override
  public long countActiveUnusedGrants(UUID campaignId, Instant now) {
    return grantRepository.countByCampaignIdAndStatusAndExpiresAtAfter(campaignId, "ISSUED", now);
  }

  @Override
  public AdmissionGrant saveGrant(AdmissionGrant grant) {
    AdmissionGrantJpaEntity existing = grantRepository.findById(grant.id()).orElse(null);
    AdmissionGrantJpaEntity saved;
    if (existing == null) {
      saved =
          grantRepository.saveAndFlush(
              new AdmissionGrantJpaEntity(
                  grant.id(),
                  grant.campaignId(),
                  grant.customerId(),
                  grant.queueEntryId(),
                  grant.status().name(),
                  grant.issuedAt(),
                  grant.expiresAt(),
                  grant.version()));
    } else {
      existing.setStatus(grant.status().name());
      saved = grantRepository.saveAndFlush(existing);
    }
    return toGrant(saved);
  }

  @Override
  public Optional<GrantBinding> findActiveOrRevokingBinding(UUID grantId) {
    return bindingRepository
        .findFirstByGrantIdAndStatusIn(grantId, ACTIVE_BINDING_STATUSES)
        .map(JpaWaitingRoomRepository::toBinding);
  }

  @Override
  public long findMaxBindingGeneration(UUID grantId) {
    return bindingRepository.findMaxBindingGeneration(grantId);
  }

  @Override
  public GrantBinding saveBinding(GrantBinding binding) {
    GrantBindingJpaEntity existing = bindingRepository.findById(binding.id()).orElse(null);
    GrantBindingJpaEntity saved;
    if (existing == null) {
      saved =
          bindingRepository.saveAndFlush(
              new GrantBindingJpaEntity(
                  binding.id(),
                  binding.grantId(),
                  binding.performanceId(),
                  binding.laneId(),
                  binding.bindingGeneration(),
                  binding.status().name(),
                  binding.signedEvidence(),
                  binding.createdAt(),
                  binding.updatedAt(),
                  binding.version()));
    } else {
      existing.setStatus(binding.status().name());
      existing.setSignedEvidence(binding.signedEvidence());
      existing.setUpdatedAt(binding.updatedAt());
      saved = bindingRepository.saveAndFlush(existing);
    }
    return toBinding(saved);
  }

  private static WaitingRoom toRoom(WaitingRoomJpaEntity e) {
    return new WaitingRoom(
        e.getCampaignId(),
        QueueOrderPolicy.valueOf(e.getQueueOrderPolicy()),
        e.getPrequeueOpensAt(),
        e.getSalesStartsAt(),
        e.getSalesEndsAt(),
        e.getPermitTtlSeconds(),
        RoomStatus.valueOf(e.getStatus()),
        e.isCohortFrozen(),
        e.getFreezeSeedHex(),
        e.getFrozenAt(),
        e.getServedPosition(),
        e.getEffectiveRevision(),
        e.getVersion(),
        e.getCreatedAt(),
        e.getUpdatedAt());
  }

  private static QueueEntry toEntry(QueueEntryJpaEntity e) {
    return new QueueEntry(
        e.getId(),
        e.getCampaignId(),
        e.getCustomerId(),
        EntryStatus.valueOf(e.getStatus()),
        e.isPrequeueMember(),
        e.getJoinedAt(),
        e.getAssignedRank(),
        e.getVersion(),
        e.getUpdatedAt());
  }

  private static AdmissionGrant toGrant(AdmissionGrantJpaEntity e) {
    return new AdmissionGrant(
        e.getId(),
        e.getCampaignId(),
        e.getCustomerId(),
        e.getQueueEntryId(),
        GrantStatus.valueOf(e.getStatus()),
        e.getIssuedAt(),
        e.getExpiresAt(),
        e.getVersion());
  }

  private static GrantBinding toBinding(GrantBindingJpaEntity e) {
    return new GrantBinding(
        e.getId(),
        e.getGrantId(),
        e.getPerformanceId(),
        e.getLaneId(),
        e.getBindingGeneration(),
        BindingStatus.valueOf(e.getStatus()),
        e.getSignedEvidence(),
        e.getCreatedAt(),
        e.getUpdatedAt(),
        e.getVersion());
  }
}
