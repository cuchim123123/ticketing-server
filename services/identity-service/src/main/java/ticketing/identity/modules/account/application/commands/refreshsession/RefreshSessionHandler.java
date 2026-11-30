package ticketing.identity.modules.account.application.commands.refreshsession;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.identity.modules.account.application.exceptions.InvalidSessionException;
import ticketing.identity.modules.account.application.ports.outbound.AccessTokenIssuer;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;

public final class RefreshSessionHandler {
  private final RefreshSessionStore refreshSessions;
  private final UserRepository users;
  private final AccessTokenIssuer accessTokenIssuer;
  private final Clock clock;

  public RefreshSessionHandler(
      RefreshSessionStore refreshSessions,
      UserRepository users,
      AccessTokenIssuer accessTokenIssuer,
      Clock clock) {
    this.refreshSessions =
        Objects.requireNonNull(refreshSessions, "refreshSessions must not be null");
    this.users = Objects.requireNonNull(users, "users must not be null");
    this.accessTokenIssuer =
        Objects.requireNonNull(accessTokenIssuer, "accessTokenIssuer must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public RefreshSessionResult handle(RefreshSessionCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    if (command.rawRefreshToken() == null || command.rawRefreshToken().isBlank()) {
      throw new InvalidSessionException("Refresh token is required");
    }
    Instant now = clock.instant();
    RefreshSessionStore.RotatedSession rotated =
        refreshSessions
            .rotate(command.rawRefreshToken(), now)
            .orElseThrow(
                () -> new InvalidSessionException("Refresh session is invalid or expired"));
    User user =
        users
            .findById(rotated.userId())
            .orElseThrow(() -> new InvalidSessionException("Session user no longer exists"));
    user.ensureActive();

    AccessTokenIssuer.IssuedAccessToken issued = accessTokenIssuer.issue(user, now);
    return new RefreshSessionResult(issued.token(), rotated.newRefreshToken(), issued.expiresAt());
  }
}
