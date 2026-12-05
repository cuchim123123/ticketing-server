package ticketing.admission.modules.waitingroom.application.commands.closewaitingroom;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

public final class CloseWaitingRoomHandler {
  private final WaitingRoomRepository repository;
  private final TransactionRunner transactions;
  private final Clock clock;

  public CloseWaitingRoomHandler(
      WaitingRoomRepository repository, TransactionRunner transactions, Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public CloseWaitingRoomResult handle(CloseWaitingRoomCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    return transactions.execute(
        () -> {
          Optional<WaitingRoom> optRoom = repository.findRoomForUpdate(command.campaignId());
          if (optRoom.isEmpty()) {
            return new CloseWaitingRoomResult(command.campaignId(), "NOT_FOUND", 0, 0);
          }
          WaitingRoom room = optRoom.get();
          room.closeTerminally(now);
          repository.saveRoom(room);
          int revokedEntries = repository.revokeActiveEntriesForCampaign(command.campaignId(), now);
          int revokedGrants = repository.revokeActiveGrantsForCampaign(command.campaignId(), now);
          return new CloseWaitingRoomResult(
              room.campaignId(), room.status().name(), revokedEntries, revokedGrants);
        });
  }
}
