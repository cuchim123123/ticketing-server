package ticketing.admission.modules.waitingroom.application.commands.openwaitingroom;

import java.time.Clock;
import java.util.Locale;
import java.util.Objects;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.valueobjects.QueueOrderPolicy;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

public final class OpenWaitingRoomHandler {
  private final WaitingRoomRepository repository;
  private final TransactionRunner transactions;
  private final Clock clock;

  public OpenWaitingRoomHandler(
      WaitingRoomRepository repository, TransactionRunner transactions, Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public OpenWaitingRoomResult handle(OpenWaitingRoomCommand command) {
    Objects.requireNonNull(command, "command required");
    QueueOrderPolicy policy =
        QueueOrderPolicy.valueOf(command.queueOrderPolicy().trim().toUpperCase(Locale.ROOT));
    int ttl = command.permitTtlSeconds() == null ? 120 : command.permitTtlSeconds();
    return transactions.execute(
        () -> {
          WaitingRoom room =
              repository
                  .findRoom(command.campaignId())
                  .orElseGet(
                      () ->
                          repository.saveRoom(
                              WaitingRoom.createOpen(
                                  command.campaignId(),
                                  policy,
                                  command.prequeueOpensAt(),
                                  command.salesStartsAt(),
                                  command.salesEndsAt(),
                                  ttl,
                                  clock.instant())));
          return new OpenWaitingRoomResult(
              room.campaignId(), room.status().name(), room.queueOrderPolicy().name());
        });
  }
}
