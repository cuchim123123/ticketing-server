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
          var existing = repository.findRoom(command.campaignId());
          WaitingRoom room;
          if (existing.isPresent()) {
            room = existing.get();
          } else {
            var now = clock.instant();
            room =
                repository.saveRoom(
                    WaitingRoom.createOpen(
                        command.campaignId(),
                        policy,
                        command.prequeueOpensAt(),
                        command.salesStartsAt(),
                        command.salesEndsAt(),
                        ttl,
                        command.visibility(),
                        command.eligibleGroupIds(),
                        now));
            repository.enqueueKafkaEvent(
                room.campaignId(),
                room.version(),
                "WaitingRoomOpened",
                "{\"eventType\":\"WaitingRoomOpened\",\"campaignId\":\""
                    + room.campaignId()
                    + "\",\"status\":\""
                    + room.status().name()
                    + "\",\"queueOrderPolicy\":\""
                    + room.queueOrderPolicy().name()
                    + "\",\"sourceVersion\":"
                    + (room.version() + 1L)
                    + ",\"occurredAt\":\""
                    + now
                    + "\"}",
                now);
          }
          return new OpenWaitingRoomResult(
              room.campaignId(), room.status().name(), room.queueOrderPolicy().name());
        });
  }
}
