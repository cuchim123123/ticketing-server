package ticketing.identity.modules.account.application.ports.outbound;

import java.time.Instant;
import java.util.Optional;
import ticketing.identity.modules.account.domain.valueobjects.UserId;

public interface RefreshSessionStore {
  String issueRefreshToken(UserId userId, Instant now);

  Optional<RotatedSession> rotate(String rawRefreshToken, Instant now);

  void revoke(String rawRefreshToken, Instant now);

  int revokeAllForUser(UserId userId, Instant now);

  record RotatedSession(UserId userId, String newRefreshToken) {}
}
