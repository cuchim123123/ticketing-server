package ticketing.identity.modules.account.application.ports.outbound;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import ticketing.identity.modules.account.domain.aggregates.User;

public interface AccessTokenIssuer {
  default IssuedAccessToken issue(User user, Instant now) {
    return issue(user, Set.of(), now);
  }

  IssuedAccessToken issue(User user, Set<UUID> activeGroupIds, Instant now);

  record IssuedAccessToken(String token, Instant expiresAt) {}
}
