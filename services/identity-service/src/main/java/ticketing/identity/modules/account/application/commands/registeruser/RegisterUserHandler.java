package ticketing.identity.modules.account.application.commands.registeruser;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.stream.Collectors;
import ticketing.identity.modules.account.application.exceptions.EmailAlreadyRegisteredException;
import ticketing.identity.modules.account.application.ports.outbound.AccessTokenIssuer;
import ticketing.identity.modules.account.application.ports.outbound.IdGenerator;
import ticketing.identity.modules.account.application.ports.outbound.IdentityOutboxPort;
import ticketing.identity.modules.account.application.ports.outbound.PasswordHasher;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.exceptions.IdentityDomainException;
import ticketing.identity.modules.account.domain.valueobjects.DisplayName;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.PasswordHash;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;
import ticketing.identity.modules.account.domain.valueobjects.UserId;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class RegisterUserHandler {
  private static final int MIN_PASSWORD_LENGTH = 8;
  private static final int MAX_PASSWORD_LENGTH = 128;

  private final UserRepository users;
  private final IdentityOutboxPort outbox;
  private final PasswordHasher passwordHasher;
  private final AccessTokenIssuer accessTokenIssuer;
  private final RefreshSessionStore refreshSessions;
  private final IdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public RegisterUserHandler(
      UserRepository users,
      PasswordHasher passwordHasher,
      AccessTokenIssuer accessTokenIssuer,
      RefreshSessionStore refreshSessions,
      IdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(
        users,
        null,
        passwordHasher,
        accessTokenIssuer,
        refreshSessions,
        idGenerator,
        transactions,
        clock);
  }

  public RegisterUserHandler(
      UserRepository users,
      IdentityOutboxPort outbox,
      PasswordHasher passwordHasher,
      AccessTokenIssuer accessTokenIssuer,
      RefreshSessionStore refreshSessions,
      IdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.users = Objects.requireNonNull(users, "users must not be null");
    this.outbox = outbox;
    this.passwordHasher = Objects.requireNonNull(passwordHasher, "passwordHasher must not be null");
    this.accessTokenIssuer =
        Objects.requireNonNull(accessTokenIssuer, "accessTokenIssuer must not be null");
    this.refreshSessions =
        Objects.requireNonNull(refreshSessions, "refreshSessions must not be null");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public RegisterUserResult handle(RegisterUserCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    Email email = new Email(command.email());
    DisplayName displayName = new DisplayName(command.displayName());
    validateRawPassword(command.rawPassword());
    // Perform expensive BCrypt hashing outside the database transaction.
    PasswordHash passwordHash = passwordHasher.hash(command.rawPassword());
    Instant now = clock.instant();

    return transactions.execute(
        () -> {
          if (users.existsByEmail(email)) {
            throw new EmailAlreadyRegisteredException(email.value());
          }
          User user = User.register(new UserId(idGenerator.nextId()), email, displayName, now);
          users.saveNewUser(user, passwordHash);
          if (outbox != null) {
            outbox.recordUserRegistered(user, now);
          }
          AccessTokenIssuer.IssuedAccessToken issued = accessTokenIssuer.issue(user, now);
          String refreshToken = refreshSessions.issueRefreshToken(user.id(), now);
          return new RegisterUserResult(
              user.id().value(),
              user.email().value(),
              user.displayName().value(),
              user.roles().stream().map(RoleCode::name).collect(Collectors.toSet()),
              user.eligibilityVersion(),
              issued.token(),
              refreshToken,
              issued.expiresAt());
        });
  }

  private static void validateRawPassword(String rawPassword) {
    if (rawPassword == null
        || rawPassword.length() < MIN_PASSWORD_LENGTH
        || rawPassword.length() > MAX_PASSWORD_LENGTH) {
      throw new IdentityDomainException("Password must be between 8 and 128 characters");
    }
  }
}
