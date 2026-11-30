package ticketing.identity.modules.account.application.commands.updateprofile;

import java.time.Clock;
import java.util.Objects;
import ticketing.identity.modules.account.application.exceptions.UserNotFoundException;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.DisplayName;
import ticketing.identity.modules.account.domain.valueobjects.UserId;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class UpdateProfileHandler {
  private final UserRepository users;
  private final TransactionRunner transactions;
  private final Clock clock;

  public UpdateProfileHandler(UserRepository users, TransactionRunner transactions, Clock clock) {
    this.users = Objects.requireNonNull(users, "users must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public UpdateProfileResult handle(UpdateProfileCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    DisplayName nextName = new DisplayName(command.displayName());
    return transactions.execute(
        () -> {
          User user =
              users
                  .findById(new UserId(command.userId()))
                  .orElseThrow(() -> new UserNotFoundException(command.userId()));
          user.ensureActive();
          user.updateDisplayName(nextName, clock.instant());
          User saved = users.updateUser(user);
          return new UpdateProfileResult(
              saved.id().value(),
              saved.email().value(),
              saved.displayName().value(),
              saved.version());
        });
  }
}
