package ticketing.identity.modules.account.application.commands.removerole;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.application.exceptions.UserNotFoundException;
import ticketing.identity.modules.account.application.ports.outbound.IdentityOutboxPort;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.exceptions.IdentityDomainException;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;
import ticketing.identity.modules.account.domain.valueobjects.UserId;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class RemoveRoleHandler {
  private final UserRepository users;
  private final IdentityOutboxPort outbox;
  private final TransactionRunner transactions;
  private final Clock clock;

  public RemoveRoleHandler(
      UserRepository users,
      IdentityOutboxPort outbox,
      TransactionRunner transactions,
      Clock clock) {
    this.users = Objects.requireNonNull(users, "users must not be null");
    this.outbox = Objects.requireNonNull(outbox, "outbox must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public RemoveRoleResult handle(RemoveRoleCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    RoleCode role = parseRole(command.roleCode());
    return transactions.execute(
        () -> {
          User user =
              users
                  .findById(new UserId(command.userId()))
                  .orElseThrow(() -> new UserNotFoundException(command.userId()));
          Instant now = clock.instant();
          boolean changed = user.removeRole(role, now);
          User saved = changed ? users.updateUser(user) : user;
          if (changed) {
            outbox.recordUserAccessChanged(saved, now);
          }
          return new RemoveRoleResult(
              saved.id().value(),
              saved.roles().stream().map(RoleCode::name).collect(Collectors.toSet()),
              saved.eligibilityVersion());
        });
  }

  private static RoleCode parseRole(String code) {
    if (code == null || code.isBlank()) {
      throw new IdentityDomainException("Role code is required");
    }
    try {
      return RoleCode.valueOf(code.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      throw new IdentityDomainException("Unknown role code: " + code);
    }
  }
}
