package ticketing.admission.modules.waitingroom.application.commands.issuegrants;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.application.ports.outbound.AdmissionIdGenerator;
import ticketing.admission.modules.waitingroom.application.ports.outbound.AdmissionMetricsPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.AdmissionGrant;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;
import ticketing.admission.modules.waitingroom.domain.policies.AdaptiveCapacityPolicy;
import ticketing.admission.modules.waitingroom.domain.valueobjects.GrantStatus;
import ticketing.admission.modules.waitingroom.domain.valueobjects.QueueOrderPolicy;
import ticketing.admission.modules.waitingroom.domain.valueobjects.RoomStatus;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

public final class IssueGrantsHandler {
  private final WaitingRoomRepository repository;
  private final AdmissionIdGenerator idGenerator;
  private final AdaptiveCapacityPolicy capacityPolicy;
  private final TransactionRunner transactions;
  private final Clock clock;
  private final AdmissionMetricsPort metrics;

  public IssueGrantsHandler(
      WaitingRoomRepository repository,
      AdmissionIdGenerator idGenerator,
      AdaptiveCapacityPolicy capacityPolicy,
      TransactionRunner transactions,
      Clock clock) {
    this(repository, idGenerator, capacityPolicy, transactions, clock, AdmissionMetricsPort.noop());
  }

  public IssueGrantsHandler(
      WaitingRoomRepository repository,
      AdmissionIdGenerator idGenerator,
      AdaptiveCapacityPolicy capacityPolicy,
      TransactionRunner transactions,
      Clock clock,
      AdmissionMetricsPort metrics) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.capacityPolicy = Objects.requireNonNull(capacityPolicy, "capacityPolicy");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.metrics = Objects.requireNonNull(metrics, "metrics required");
  }

  public IssueGrantsResult handle(IssueGrantsCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    metrics.recordCapacitySignalObserved(command.signals().observedAt());
    return transactions.execute(
        () -> {
          WaitingRoom room =
              repository
                  .findRoomForUpdate(command.campaignId())
                  .orElseThrow(
                      () -> new AdmissionDomainException("ROOM_NOT_FOUND", "Room missing"));
          if (room.status() == RoomStatus.CLOSED) {
            return new IssueGrantsResult(command.campaignId(), 0, List.of(), room.status().name());
          }
          if (!now.isBefore(room.salesEndsAt())) {
            room.closeTerminally(now);
            repository.saveRoom(room);
            return new IssueGrantsResult(command.campaignId(), 0, List.of(), room.status().name());
          }
          // Freeze barrier: never issue randomized-prequeue grants before cohort is frozen!
          if (room.queueOrderPolicy() == QueueOrderPolicy.RANDOMIZED_PREQUEUE_THEN_FIFO
              && !room.cohortFrozen()) {
            return new IssueGrantsResult(command.campaignId(), 0, List.of(), room.status().name());
          }
          if (command.signals().availableStockEstimate() <= 0) {
            room.pause(now);
            repository.saveRoom(room);
            return new IssueGrantsResult(command.campaignId(), 0, List.of(), room.status().name());
          }
          if (room.status() == RoomStatus.PAUSED
              && command.signals().availableStockEstimate() > 0) {
            room.resume(now);
          }
          int permitted =
              capacityPolicy.computePermittedGrants(command.campaignId(), command.signals(), now);
          if (permitted <= 0) {
            repository.saveRoom(room);
            return new IssueGrantsResult(command.campaignId(), 0, List.of(), room.status().name());
          }
          List<QueueEntry> nextBatch =
              repository.findWaitingEntriesOrdered(command.campaignId(), permitted);
          List<UUID> issuedIds = new ArrayList<>(nextBatch.size());
          Instant expiresAt = room.computePermitExpiry(now);
          for (QueueEntry entry : nextBatch) {
            entry.markGranted(now);
            repository.saveEntry(entry);
            AdmissionGrant grant =
                repository.saveGrant(
                    new AdmissionGrant(
                        idGenerator.nextId(),
                        command.campaignId(),
                        entry.customerId(),
                        entry.id(),
                        GrantStatus.ISSUED,
                        now,
                        expiresAt,
                        0L));
            issuedIds.add(grant.id());
          }
          room.advanceServedPosition(issuedIds.size(), now);
          WaitingRoom savedRoom = repository.saveRoom(room);
          if (!issuedIds.isEmpty()) {
            metrics.recordGrantsIssued(issuedIds.size());
            repository.enqueueKafkaEvent(
                savedRoom.campaignId(),
                savedRoom.version(),
                "AdmissionGrantsIssued",
                "{\"eventType\":\"AdmissionGrantsIssued\",\"campaignId\":\""
                    + savedRoom.campaignId()
                    + "\",\"issuedCount\":"
                    + issuedIds.size()
                    + ",\"servedPosition\":"
                    + savedRoom.servedPosition()
                    + ",\"sourceVersion\":"
                    + (savedRoom.version() + 1L)
                    + ",\"occurredAt\":\""
                    + now
                    + "\"}",
                now);
          }
          return new IssueGrantsResult(
              command.campaignId(), issuedIds.size(), issuedIds, savedRoom.status().name());
        });
  }
}
