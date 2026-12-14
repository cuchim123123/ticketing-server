package ticketing.admission.modules.waitingroom.application.commands.joinqueue;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import ticketing.admission.modules.waitingroom.application.exceptions.DuplicateActiveQueueEntryException;
import ticketing.admission.modules.waitingroom.application.ports.outbound.AdmissionIdGenerator;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;
import ticketing.admission.modules.waitingroom.domain.valueobjects.EntryStatus;
import ticketing.admission.modules.waitingroom.domain.valueobjects.QueueOrderPolicy;
import ticketing.admission.modules.waitingroom.domain.valueobjects.RoomStatus;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

public final class JoinQueueHandler {
  private final WaitingRoomRepository repository;
  private final AdmissionIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public JoinQueueHandler(
      WaitingRoomRepository repository,
      AdmissionIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public JoinQueueResult handle(JoinQueueCommand command) {
    Objects.requireNonNull(command, "command required");
    try {
      return joinTransactional(command);
    } catch (DuplicateActiveQueueEntryException ex) {
      // AUD-20: Concurrent duplicate join on uq_queue_entries_active returns existing active entry
      // idempotently instead of surfacing HTTP 500!
      Optional<QueueEntry> raced =
          transactions.execute(
              () -> repository.findActiveEntry(command.campaignId(), command.customerId()));
      if (raced.isPresent()) {
        QueueEntry e = raced.get();
        return new JoinQueueResult(
            e.id(),
            e.campaignId(),
            e.status().name(),
            e.prequeueMember(),
            e.assignedRank(),
            true,
            e.joinedAt());
      }
      throw ex;
    }
  }

  private JoinQueueResult joinTransactional(JoinQueueCommand command) {
    return transactions.execute(
        () -> {
          WaitingRoom room =
              repository
                  .findRoom(command.campaignId())
                  .orElseThrow(
                      () ->
                          new AdmissionDomainException(
                              "ROOM_NOT_FOUND", "Waiting room not found: " + command.campaignId()));
          Instant now = clock.instant();
          if (room.status() == RoomStatus.CLOSED || !now.isBefore(room.salesEndsAt())) {
            throw new AdmissionDomainException("ROOM_CLOSED", "Waiting room is closed");
          }
          if (!room.isCustomerEligible(command.customerGroupIds())) {
            throw new AdmissionDomainException(
                "RESTRICTED_CAMPAIGN_FORBIDDEN",
                "Customer is not a member of an eligible group for this restricted waiting room");
          }
          // Idempotent reconnect: return existing active entry without reranking!
          Optional<QueueEntry> existing =
              repository.findActiveEntry(command.campaignId(), command.customerId());
          if (existing.isPresent()) {
            QueueEntry e = existing.get();
            return new JoinQueueResult(
                e.id(),
                e.campaignId(),
                e.status().name(),
                e.prequeueMember(),
                e.assignedRank(),
                true,
                e.joinedAt());
          }
          if (room.prequeueOpensAt() != null
              && now.isBefore(room.prequeueOpensAt())
              && now.isBefore(room.salesStartsAt())) {
            throw new AdmissionDomainException("ROOM_NOT_OPEN", "Waiting room has not opened yet");
          }
          boolean isPrequeue =
              room.queueOrderPolicy() == QueueOrderPolicy.RANDOMIZED_PREQUEUE_THEN_FIFO
                  && !room.cohortFrozen()
                  && now.isBefore(room.salesStartsAt());
          Long rank;
          if (isPrequeue) {
            rank = null;
          } else {
            if (room.queueOrderPolicy() == QueueOrderPolicy.RANDOMIZED_PREQUEUE_THEN_FIFO
                && !room.cohortFrozen()) {
              throw new AdmissionDomainException(
                  "COHORT_FREEZE_PENDING",
                  "Prequeue cohort freeze is in progress; retry join shortly");
            }
            rank = repository.allocateNextRankAtomically(command.campaignId(), now);
          }
          QueueEntry created =
              repository.saveEntry(
                  new QueueEntry(
                      idGenerator.nextId(),
                      command.campaignId(),
                      command.customerId(),
                      EntryStatus.WAITING,
                      isPrequeue,
                      now,
                      rank,
                      0L,
                      now));
          return new JoinQueueResult(
              created.id(),
              created.campaignId(),
              created.status().name(),
              created.prequeueMember(),
              created.assignedRank(),
              false,
              created.joinedAt());
        });
  }
}
