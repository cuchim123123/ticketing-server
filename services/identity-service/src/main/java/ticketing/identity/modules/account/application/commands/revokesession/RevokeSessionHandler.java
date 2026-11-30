package ticketing.identity.modules.account.application.commands.revokesession;

import java.time.Clock;
import java.util.Objects;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;

public final class RevokeSessionHandler {
  private final RefreshSessionStore refreshSessions;
  private final Clock clock;

  public RevokeSessionHandler(RefreshSessionStore refreshSessions, Clock clock) {
    this.refreshSessions =
        Objects.requireNonNull(refreshSessions, "refreshSessions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public void handle(RevokeSessionCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    if (command.rawRefreshToken() == null || command.rawRefreshToken().isBlank()) {
      return;
    }
    refreshSessions.revoke(command.rawRefreshToken(), clock.instant());
  }
}
