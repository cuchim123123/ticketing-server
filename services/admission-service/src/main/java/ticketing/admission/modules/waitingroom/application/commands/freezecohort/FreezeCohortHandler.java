package ticketing.admission.modules.waitingroom.application.commands.freezecohort;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import ticketing.admission.modules.waitingroom.application.ports.outbound.CohortRankerPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

/**
 * ADR-03 Durable Resumable Cohort Freeze: Persists a single immutable CSPRNG seed ONCE under row
 * lock, computes single-pass O(N) HMAC-SHA256 rank scores with one reused Mac, and persists
 * immutable assigned ranks in bounded transactional chunks without ever reranking on restart.
 */
public final class FreezeCohortHandler {
  private static final int PERSIST_CHUNK_SIZE = 1_000;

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
    // Phase 1: Persist single immutable CSPRNG seed once under FOR UPDATE lock
    SeedState seedState =
        transactions.execute(
            () -> {
              WaitingRoom room =
                  repository
                      .findRoomForUpdate(command.campaignId())
                      .orElseThrow(
                          () ->
                              new AdmissionDomainException(
                                  "ROOM_NOT_FOUND",
                                  "Waiting room not found: " + command.campaignId()));
              String seed = room.ensureFreezeSeed(candidateSeed, clock.instant());
              repository.saveRoom(room);
              return new SeedState(seed, room.cohortFrozen());
            });
    if (seedState.alreadyFrozen()) {
      return new FreezeCohortResult(command.campaignId(), seedState.seedHex(), 0, true);
    }

    // Phase 2: Load unranked prequeue entrants and precompute HMAC scores ONCE in O(N) outside
    // write locks
    List<QueueEntry> unranked =
        transactions.execute(() -> repository.findUnrankedPrequeueEntries(command.campaignId()));
    List<UUID> entryIds = new ArrayList<>(unranked.size());
    for (QueueEntry entry : unranked) {
      entryIds.add(entry.id());
    }
    Map<UUID, Long> scores = ranker.scoreBatch(seedState.seedHex(), command.campaignId(), entryIds);
    List<QueueEntry> ordered =
        unranked.stream()
            .sorted(
                Comparator.comparingLong((QueueEntry e) -> scores.getOrDefault(e.id(), 0L))
                    .thenComparing(QueueEntry::id))
            .toList();

    // Phase 3: Assign ranks and persist in bounded transactional chunks (1,000 rows/tx)
    long baseRank =
        transactions.execute(
            () -> {
              WaitingRoom room =
                  repository
                      .findRoomForUpdate(command.campaignId())
                      .orElseThrow(
                          () -> new AdmissionDomainException("ROOM_NOT_FOUND", "Room missing"));
              long maxRank =
                  Math.max(room.nextRank(), repository.findMaxAssignedRank(command.campaignId()));
              return maxRank + 1L;
            });
    Instant now = clock.instant();
    long nextRank = baseRank;
    for (QueueEntry entry : ordered) {
      entry.assignRankIfUnset(nextRank++, now);
    }
    for (int start = 0; start < ordered.size(); start += PERSIST_CHUNK_SIZE) {
      int end = Math.min(ordered.size(), start + PERSIST_CHUNK_SIZE);
      List<QueueEntry> chunk = ordered.subList(start, end);
      transactions.executeVoid(() -> repository.saveAllEntries(chunk));
    }

    // Phase 4: Mark cohort frozen and advance room nextRank under FOR UPDATE lock
    long highestRank = ordered.isEmpty() ? baseRank - 1L : nextRank - 1L;
    transactions.executeVoid(
        () -> {
          WaitingRoom room =
              repository
                  .findRoomForUpdate(command.campaignId())
                  .orElseThrow(
                      () -> new AdmissionDomainException("ROOM_NOT_FOUND", "Room missing"));
          Instant freezeTime = clock.instant();
          room.syncNextRankAtLeast(highestRank, freezeTime);
          room.markCohortFrozen(freezeTime);
          WaitingRoom saved = repository.saveRoom(room);
          repository.enqueueKafkaEvent(
              saved.campaignId(),
              saved.version(),
              "WaitingRoomCohortFrozen",
              "{\"eventType\":\"WaitingRoomCohortFrozen\",\"campaignId\":\""
                  + saved.campaignId()
                  + "\",\"rankedPrequeueCount\":"
                  + ordered.size()
                  + ",\"sourceVersion\":"
                  + (saved.version() + 1L)
                  + ",\"occurredAt\":\""
                  + freezeTime
                  + "\"}",
              freezeTime);
        });
    return new FreezeCohortResult(command.campaignId(), seedState.seedHex(), ordered.size(), true);
  }

  private record SeedState(String seedHex, boolean alreadyFrozen) {}
}
