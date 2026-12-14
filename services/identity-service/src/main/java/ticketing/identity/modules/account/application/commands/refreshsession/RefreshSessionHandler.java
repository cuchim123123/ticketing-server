package ticketing.identity.modules.account.application.commands.refreshsession;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import ticketing.identity.modules.account.application.exceptions.InvalidSessionException;
import ticketing.identity.modules.account.application.ports.outbound.AccessTokenIssuer;
import ticketing.identity.modules.account.application.ports.outbound.AccountReadPort;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.UserStatus;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class RefreshSessionHandler {
  private final RefreshSessionStore refreshSessions;
  private final UserRepository users;
  private final AccountReadPort accountReadPort;
  private final AccessTokenIssuer accessTokenIssuer;
  private final TransactionRunner transactions;
  private final Clock clock;

  public RefreshSessionHandler(
      RefreshSessionStore refreshSessions,
      UserRepository users,
      AccessTokenIssuer accessTokenIssuer,
      TransactionRunner transactions,
      Clock clock) {
    this(refreshSessions, users, null, accessTokenIssuer, transactions, clock);
  }

  public RefreshSessionHandler(
      RefreshSessionStore refreshSessions,
      UserRepository users,
      AccountReadPort accountReadPort,
      AccessTokenIssuer accessTokenIssuer,
      TransactionRunner transactions,
      Clock clock) {
    this.refreshSessions =
        Objects.requireNonNull(refreshSessions, "refreshSessions must not be null");
    this.users = Objects.requireNonNull(users, "users must not be null");
    this.accountReadPort = accountReadPort;
    this.accessTokenIssuer =
        Objects.requireNonNull(accessTokenIssuer, "accessTokenIssuer must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public RefreshSessionResult handle(RefreshSessionCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    if (command.rawRefreshToken() == null || command.rawRefreshToken().isBlank()) {
      throw new InvalidSessionException("Refresh token is required");
    }
    Instant now = clock.instant();
    // Commit family revocation on reuse BEFORE throwing InvalidSessionException.
    Optional<RefreshSessionResult> outcome =
        transactions.execute(
            () -> {
              Optional<RefreshSessionStore.RotatedSession> rotatedOpt =
                  refreshSessions.rotate(command.rawRefreshToken(), now);
              if (rotatedOpt.isEmpty()) {
                return Optional.empty();
              }
              RefreshSessionStore.RotatedSession rotated = rotatedOpt.get();
              Optional<User> userOpt = users.findById(rotated.userId());
              if (userOpt.isEmpty() || userOpt.get().status() != UserStatus.ACTIVE) {
                // Commit revocation of all sessions for suspended/deleted user before returning
                // 401.
                refreshSessions.revokeAllForUser(rotated.userId(), now);
                return Optional.empty();
              }
              User user = userOpt.get();
              Set<UUID> activeGroups =
                  accountReadPort == null
                      ? Set.of()
                      : accountReadPort.findActiveGroupIdsByUserId(user.id().value());
              AccessTokenIssuer.IssuedAccessToken issued =
                  accessTokenIssuer.issue(user, activeGroups, now);
              return Optional.of(
                  new RefreshSessionResult(
                      issued.token(), rotated.newRefreshToken(), issued.expiresAt()));
            });
    return outcome.orElseThrow(
        () -> new InvalidSessionException("Refresh session is invalid, expired, or revoked"));
  }
}
