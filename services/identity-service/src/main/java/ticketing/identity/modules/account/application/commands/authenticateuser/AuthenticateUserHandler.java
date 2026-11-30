package ticketing.identity.modules.account.application.commands.authenticateuser;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.application.exceptions.InvalidCredentialsException;
import ticketing.identity.modules.account.application.ports.outbound.AccessTokenIssuer;
import ticketing.identity.modules.account.application.ports.outbound.PasswordHasher;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.PasswordHash;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class AuthenticateUserHandler {
  private final UserRepository users;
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
    this.users = Objects.requireNonNull(users, "users must not be null");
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
      throw new InvalidCredentialsException();
    }

    User user = users.findByEmail(email).orElseThrow(InvalidCredentialsException::new);
    PasswordHash storedHash =
        users.findPasswordHashByUserId(user.id()).orElseThrow(InvalidCredentialsException::new);
    if (!passwordHasher.matches(command.rawPassword(), storedHash)) {
      throw new InvalidCredentialsException();
    }
    user.ensureActive();

    Instant now = clock.instant();
    String refreshToken =
        transactions.execute(() -> refreshSessions.issueRefreshToken(user.id(), now));
    AccessTokenIssuer.IssuedAccessToken issued = accessTokenIssuer.issue(user, now);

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
