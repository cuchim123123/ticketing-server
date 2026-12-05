package ticketing.admission.modules.waitingroom.application.commands.expiregrants;

import java.time.Clock;
import java.util.Objects;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

public final class ExpireGrantsHandler {
  private final WaitingRoomRepository repository;
  private final TransactionRunner transactions;
  private final Clock clock;

  public ExpireGrantsHandler(
      WaitingRoomRepository repository, TransactionRunner transactions, Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ExpireGrantsResult handle(ExpireGrantsCommand command) {
    Objects.requireNonNull(command, "command required");
    int expired =
        transactions.execute(
            () -> repository.expireGrantsBatch(clock.instant(), command.batchLimit()));
    return new ExpireGrantsResult(expired);
  }
}
