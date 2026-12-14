package ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import ticketing.admission.modules.waitingroom.application.exceptions.DuplicateActiveQueueEntryException;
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
  private final SpringDataAdmissionKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataAdmissionKafkaOutboxCursorRepository kafkaCursorRepository;

  public JpaWaitingRoomRepository(
      SpringDataWaitingRoomRepository roomRepository,
      SpringDataQueueEntryRepository entryRepository,
      SpringDataAdmissionGrantRepository grantRepository,
      SpringDataGrantBindingRepository bindingRepository,
      SpringDataAdmissionKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataAdmissionKafkaOutboxCursorRepository kafkaCursorRepository) {
    this.roomRepository = Objects.requireNonNull(roomRepository, "roomRepository required");
    this.entryRepository = Objects.requireNonNull(entryRepository, "entryRepository required");
    this.grantRepository = Objects.requireNonNull(grantRepository, "grantRepository required");
    this.bindingRepository =
        Objects.requireNonNull(bindingRepository, "bindingRepository required");
    this.kafkaOutboxRepository =
        Objects.requireNonNull(kafkaOutboxRepository, "kafkaOutboxRepository required");
    this.kafkaCursorRepository =
        Objects.requireNonNull(kafkaCursorRepository, "kafkaCursorRepository required");
  }

  @Override
  public void enqueueKafkaEvent(
      UUID aggregateId, long aggregateVersion, String eventType, String payloadJson, Instant now) {
    String partitionKey = aggregateId.toString();
    long seq = kafkaCursorRepository.allocateNextSequence(partitionKey, now);
    UUID outboxId =
        ticketing.admission.modules.waitingroom.infrastructure.crypto.UuidAdmissionIdGenerator
            .nextUuidV7();
    kafkaOutboxRepository.saveAndFlush(
        new AdmissionKafkaOutboxJpaEntity(
            outboxId,
            "WaitingRoom",
            aggregateId,
            aggregateVersion,
            eventType,
            "ticketing.admission.events.v1",
            partitionKey,
            seq,
            outboxId,
            outboxId,
            payloadJson,
            now));
  }

  @Override
  public Optional<WaitingRoom> findRoom(UUID campaignId) {
    return roomRepository.findById(campaignId).map(JpaWaitingRoomRepository::toRoom);
  }

  @Override
  public Optional<WaitingRoom> findRoomForUpdate(UUID campaignId) {
    return roomRepository.findByIdForUpdate(campaignId).map(JpaWaitingRoomRepository::toRoom);
  }

  @Override
  public List<WaitingRoom> findRoomsReadyToFreeze(Instant now) {
    return roomRepository.findRoomsReadyToFreeze(now).stream()
        .map(JpaWaitingRoomRepository::toRoom)
        .toList();
  }

  @Override
  public List<WaitingRoom> findRoomsReadyToIssue(Instant now) {
    return roomRepository.findRoomsReadyToIssue(now).stream()
        .map(JpaWaitingRoomRepository::toRoom)
        .toList();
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
                  room.nextRank(),
                  room.effectiveRevision(),
                  room.visibility(),
                  String.join(",", room.eligibleGroupIds()),
                  room.version(),
                  room.createdAt(),
                  room.updatedAt()));
    } else {
      if (existing.getVersion() != room.version()) {
        throw new ObjectOptimisticLockingFailureException(
            WaitingRoomJpaEntity.class, room.campaignId());
      }
      existing.setStatus(room.status().name());
      existing.setCohortFrozen(room.cohortFrozen());
      existing.setFreezeSeedHex(room.freezeSeedHex());
      existing.setFrozenAt(room.frozenAt());
      existing.setServedPosition(room.servedPosition());
      existing.setNextRank(room.nextRank());
      existing.setUpdatedAt(room.updatedAt());
      saved = roomRepository.saveAndFlush(existing);
    }
    return toRoom(saved);
  }

  @Override
  public void linkRoomPerformances(UUID campaignId, Collection<UUID> performanceIds) {
    if (performanceIds == null || performanceIds.isEmpty()) {
      return;
    }
    Set<UUID> existing = new HashSet<>();
    for (String idStr : roomRepository.findPerformanceIdsByCampaignId(campaignId)) {
      existing.add(UUID.fromString(idStr));
    }
    for (UUID perfId : performanceIds) {
      if (perfId != null && existing.add(perfId)) {
        roomRepository.insertRoomPerformance(campaignId, perfId);
      }
    }
  }

  @Override
  public List<UUID> findPerformanceIdsByCampaignId(UUID campaignId) {
    return roomRepository.findPerformanceIdsByCampaignId(campaignId).stream()
        .map(UUID::fromString)
        .toList();
  }

  @Override
  public List<UUID> findCampaignIdsByPerformanceId(UUID performanceId) {
    return roomRepository.findCampaignIdsByPerformanceId(performanceId).stream()
        .map(UUID::fromString)
        .toList();
  }

  @Override
  public long allocateNextRankAtomically(UUID campaignId, Instant now) {
    return roomRepository.allocateNextRankAtomically(campaignId, now);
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
    int safeLimit = Math.max(1, limit);
    return entryRepository
        .findByCampaignIdAndStatusOrderByAssignedRankAscJoinedAtAsc(
            campaignId, "WAITING", PageRequest.of(0, safeLimit))
        .stream()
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
      try {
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
      } catch (DataIntegrityViolationException ex) {
        throw new DuplicateActiveQueueEntryException(
            "Concurrent active queue entry for campaign " + entry.campaignId(), ex);
      }
    } else {
      if (existing.getVersion() != entry.version()) {
        throw new ObjectOptimisticLockingFailureException(QueueEntryJpaEntity.class, entry.id());
      }
      existing.setStatus(entry.status().name());
      existing.setAssignedRank(entry.assignedRank());
      existing.setUpdatedAt(entry.updatedAt());
      saved = entryRepository.saveAndFlush(existing);
    }
    return toEntry(saved);
  }

  @Override
  public void saveAllEntries(List<QueueEntry> entries) {
    if (entries == null || entries.isEmpty()) {
      return;
    }
    List<UUID> ids = entries.stream().map(QueueEntry::id).toList();
    Map<UUID, QueueEntryJpaEntity> existingById = new HashMap<>();
    for (QueueEntryJpaEntity entity : entryRepository.findAllById(ids)) {
      existingById.put(entity.getId(), entity);
    }
    List<QueueEntryJpaEntity> toPersist = new ArrayList<>(entries.size());
    for (QueueEntry entry : entries) {
      QueueEntryJpaEntity existing = existingById.get(entry.id());
      if (existing == null) {
        toPersist.add(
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
        if (existing.getVersion() != entry.version()) {
          throw new ObjectOptimisticLockingFailureException(QueueEntryJpaEntity.class, entry.id());
        }
        existing.setStatus(entry.status().name());
        existing.setAssignedRank(entry.assignedRank());
        existing.setUpdatedAt(entry.updatedAt());
        toPersist.add(existing);
      }
    }
    entryRepository.saveAllAndFlush(toPersist);
  }

  @Override
  public int revokeActiveEntriesForCampaign(UUID campaignId, Instant now) {
    return entryRepository.revokeActiveEntriesForCampaign(campaignId, now);
  }

  @Override
  public Optional<AdmissionGrant> findGrant(UUID grantId) {
    return grantRepository.findById(grantId).map(JpaWaitingRoomRepository::toGrant);
  }

  @Override
  public Optional<AdmissionGrant> findGrantForUpdate(UUID grantId) {
    return grantRepository.findByIdForUpdate(grantId).map(JpaWaitingRoomRepository::toGrant);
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
      if (existing.getVersion() != grant.version()) {
        throw new ObjectOptimisticLockingFailureException(
            AdmissionGrantJpaEntity.class, grant.id());
      }
      existing.setStatus(grant.status().name());
      saved = grantRepository.saveAndFlush(existing);
    }
    return toGrant(saved);
  }

  @Override
  public int revokeActiveGrantsForCampaign(UUID campaignId, Instant now) {
    bindingRepository.markBindingsRevokePendingForCampaign(campaignId, now);
    return grantRepository.revokeActiveGrantsForCampaign(campaignId);
  }

  @Override
  public int expireGrantsBatch(Instant now, int limit) {
    List<AdmissionGrantJpaEntity> expired =
        grantRepository.findExpiredGrants(now, PageRequest.of(0, Math.max(1, limit)));
    if (expired.isEmpty()) {
      return 0;
    }
    List<UUID> grantIds = new ArrayList<>(expired.size());
    List<UUID> entryIds = new ArrayList<>(expired.size());
    for (AdmissionGrantJpaEntity g : expired) {
      g.setStatus("EXPIRED");
      grantIds.add(g.getId());
      entryIds.add(g.getQueueEntryId());
    }
    grantRepository.saveAllAndFlush(expired);
    entryRepository.expireEntriesByIds(entryIds, now);
    bindingRepository.markBindingsRevokePendingByGrantIds(grantIds, now);
    return expired.size();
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
                  binding.revokePending(),
                  binding.createdAt(),
                  binding.updatedAt(),
                  binding.version()));
    } else {
      if (existing.getVersion() != binding.version()) {
        throw new ObjectOptimisticLockingFailureException(
            GrantBindingJpaEntity.class, binding.id());
      }
      existing.setStatus(binding.status().name());
      existing.setSignedEvidence(binding.signedEvidence());
      existing.setRevokePending(binding.revokePending());
      existing.setUpdatedAt(binding.updatedAt());
      saved = bindingRepository.saveAndFlush(existing);
    }
    return toBinding(saved);
  }

  @Override
  public List<GrantBinding> findPendingRevocationBindings(int limit) {
    return bindingRepository
        .findByRevokePendingTrueOrderByUpdatedAtAsc(PageRequest.of(0, Math.max(1, limit)))
        .stream()
        .map(JpaWaitingRoomRepository::toBinding)
        .toList();
  }

  @Override
  public void clearBindingRevokePending(UUID bindingId, Instant now) {
    bindingRepository.clearRevokePending(bindingId, now);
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
        e.getNextRank(),
        e.getEffectiveRevision(),
        e.getVisibility(),
        parseGroupIds(e.getEligibleGroupIds()),
        e.getVersion(),
        e.getCreatedAt(),
        e.getUpdatedAt());
  }

  private static Set<String> parseGroupIds(String raw) {
    if (raw == null || raw.isBlank()) {
      return Set.of();
    }
    Set<String> out = new HashSet<>();
    for (String part : raw.split(",")) {
      String trimmed = part.trim();
      if (!trimmed.isEmpty()) {
        out.add(trimmed);
      }
    }
    return Set.copyOf(out);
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
        e.isRevokePending(),
        e.getCreatedAt(),
        e.getUpdatedAt(),
        e.getVersion());
  }
}
