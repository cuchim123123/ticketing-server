package ticketing.identity.modules.account.application.commands.suspenduser;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.identity.modules.account.application.exceptions.UserNotFoundException;
import ticketing.identity.modules.account.application.ports.outbound.IdentityOutboxPort;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.UserId;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class SuspendUserHandler {
  private final UserRepository users;
  private final RefreshSessionStore refreshSessions;
  private final IdentityOutboxPort outbox;
  private final TransactionRunner transactions;
  private final Clock clock;

  public SuspendUserHandler(
      UserRepository users,
      RefreshSessionStore refreshSessions,
      IdentityOutboxPort outbox,
      TransactionRunner transactions,
      Clock clock) {
    this.users = Objects.requireNonNull(users, "users must not be null");
    this.refreshSessions =
        Objects.requireNonNull(refreshSessions, "refreshSessions must not be null");
    this.outbox = Objects.requireNonNull(outbox, "outbox must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public SuspendUserResult handle(SuspendUserCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    return transactions.execute(
        () -> {
          User user =
              users
                  .findById(new UserId(command.userId()))
                  .orElseThrow(() -> new UserNotFoundException(command.userId()));
          Instant now = clock.instant();
          boolean changed = user.suspend(now);
          User saved = changed ? users.updateUser(user) : user;
          refreshSessions.revokeAllForUser(saved.id(), now);
          if (changed) {
            outbox.recordUserSuspended(saved, now);
          }
          return new SuspendUserResult(
              saved.id().value(), saved.status().name(), saved.eligibilityVersion());
        });
  }
}
