package ticketing.identity.modules.account.application.commands.authenticateuser;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.application.exceptions.InvalidCredentialsException;
import ticketing.identity.modules.account.application.ports.outbound.AccessTokenIssuer;
import ticketing.identity.modules.account.application.ports.outbound.AccountReadPort;
import ticketing.identity.modules.account.application.ports.outbound.PasswordHasher;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.PasswordHash;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class AuthenticateUserHandler {
  // Valid BCrypt cost-10 dummy hash used to equalize timing when email does not exist.
  private static final PasswordHash TIMING_EQUALIZER_HASH =
      new PasswordHash("$2a$10$7EqJtq98hPqEX7fNZaFWoOHi6M1sV2.x4P5kJ8aY7N5uG/5m9fQ6K");

  private final UserRepository users;
  private final AccountReadPort accountReadPort;
  private final PasswordHasher passwordHasher;
  private final AccessTokenIssuer accessTokenIssuer;
  private final RefreshSessionStore refreshSessions;
  private final TransactionRunner transactions;
  private final Clock clock;

  public AuthenticateUserHandler(
      UserRepository users,
      PasswordHasher passwordHasher,
      AccessTokenIssuer accessTokenIssuer,
      RefreshSessionStore refreshSessions,
      TransactionRunner transactions,
      Clock clock) {
    this(users, null, passwordHasher, accessTokenIssuer, refreshSessions, transactions, clock);
  }

  public AuthenticateUserHandler(
      UserRepository users,
      AccountReadPort accountReadPort,
      PasswordHasher passwordHasher,
      AccessTokenIssuer accessTokenIssuer,
      RefreshSessionStore refreshSessions,
      TransactionRunner transactions,
      Clock clock) {
    this.users = Objects.requireNonNull(users, "users must not be null");
    this.accountReadPort = accountReadPort;
    this.passwordHasher = Objects.requireNonNull(passwordHasher, "passwordHasher must not be null");
    this.accessTokenIssuer =
        Objects.requireNonNull(accessTokenIssuer, "accessTokenIssuer must not be null");
    this.refreshSessions =
        Objects.requireNonNull(refreshSessions, "refreshSessions must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public AuthenticateUserResult handle(AuthenticateUserCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    if (command.rawPassword() == null || command.rawPassword().isEmpty()) {
      throw new InvalidCredentialsException();
    }
    Email email;
    try {
      email = new Email(command.email());
    } catch (RuntimeException ex) {
      passwordHasher.matches(command.rawPassword(), TIMING_EQUALIZER_HASH);
      throw new InvalidCredentialsException();
    }

    Optional<User> userOpt = users.findByEmail(email);
    if (userOpt.isEmpty()) {
      passwordHasher.matches(command.rawPassword(), TIMING_EQUALIZER_HASH);
      throw new InvalidCredentialsException();
    }
    User user = userOpt.get();
    PasswordHash storedHash =
        users.findPasswordHashByUserId(user.id()).orElse(TIMING_EQUALIZER_HASH);
    if (!passwordHasher.matches(command.rawPassword(), storedHash)) {
      throw new InvalidCredentialsException();
    }
    user.ensureActive();

    Instant now = clock.instant();
    Set<UUID> activeGroups =
        accountReadPort == null
            ? Set.of()
            : accountReadPort.findActiveGroupIdsByUserId(user.id().value());
    String refreshToken =
        transactions.execute(() -> refreshSessions.issueRefreshToken(user.id(), now));
    AccessTokenIssuer.IssuedAccessToken issued = accessTokenIssuer.issue(user, activeGroups, now);

    return new AuthenticateUserResult(
        user.id().value(),
        user.email().value(),
        user.displayName().value(),
        user.roles().stream().map(RoleCode::name).collect(Collectors.toSet()),
        user.eligibilityVersion(),
        issued.token(),
        refreshToken,
        issued.expiresAt());
  }
}
