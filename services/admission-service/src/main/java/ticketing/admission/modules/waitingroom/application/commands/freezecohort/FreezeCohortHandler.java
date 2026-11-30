package ticketing.admission.modules.waitingroom.application.commands.freezecohort;

import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import ticketing.admission.modules.waitingroom.application.ports.outbound.CohortRankerPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

/**
 * ADR-03 Durable Resumable Cohort Freeze: Persists a single immutable CSPRNG seed ONCE in
 * PostgreSQL, computes deterministic HMAC-SHA256 rank for all prequeue entrants, and persists
 * immutable assigned ranks without ever reranking on restart.
 */
public final class FreezeCohortHandler {
  private final WaitingRoomRepository repository;
  private final CohortRankerPort ranker;
  private final TransactionRunner transactions;
  private final Clock clock;

  public FreezeCohortHandler(
      WaitingRoomRepository repository,
      CohortRankerPort ranker,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.ranker = Objects.requireNonNull(ranker, "ranker required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public FreezeCohortResult handle(FreezeCohortCommand command) {
    Objects.requireNonNull(command, "command required");
    String candidateSeed = ranker.generateCsprngSeedHex();
    // Phase 1: Persist single immutable CSPRNG seed once (resumable across crashes/restarts!)
    String durableSeed =
        transactions.execute(
            () -> {
              WaitingRoom room =
                  repository
                      .findRoom(command.campaignId())
                      .orElseThrow(
                          () ->
                              new AdmissionDomainException(
                                  "ROOM_NOT_FOUND",
                                  "Waiting room not found: " + command.campaignId()));
              String seed = room.ensureFreezeSeed(candidateSeed, clock.instant());
              repository.saveRoom(room);
              return seed;
            });

    // Phase 2: Deterministically rank all unranked prequeue entrants using durableSeed
    return transactions.execute(
        () -> {
          WaitingRoom room =
              repository
                  .findRoom(command.campaignId())
                  .orElseThrow(
                      () -> new AdmissionDomainException("ROOM_NOT_FOUND", "Room missing"));
          if (room.cohortFrozen()) {
            return new FreezeCohortResult(command.campaignId(), durableSeed, 0, true);
          }
          List<QueueEntry> unranked = repository.findUnrankedPrequeueEntries(command.campaignId());
          List<QueueEntry> ordered =
              unranked.stream()
                  .sorted(
                      Comparator.comparingLong(
                              (QueueEntry e) ->
                                  ranker.deterministicRankScore(
                                      durableSeed, command.campaignId(), e.id()))
                          .thenComparing(QueueEntry::id))
                  .toList();
          long nextRank = repository.findMaxAssignedRank(command.campaignId()) + 1L;
          Instant now = clock.instant();
          for (QueueEntry entry : ordered) {
            entry.assignRankIfUnset(nextRank++, now);
          }
          if (!ordered.isEmpty()) {
            repository.saveAllEntries(ordered);
          }
          room.markCohortFrozen(now);
          repository.saveRoom(room);
          return new FreezeCohortResult(command.campaignId(), durableSeed, ordered.size(), true);
        });
  }
}
