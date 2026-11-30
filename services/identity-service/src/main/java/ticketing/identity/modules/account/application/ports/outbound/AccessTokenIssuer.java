package ticketing.identity.modules.account.application.ports.outbound;

import java.time.Instant;
import ticketing.identity.modules.account.domain.aggregates.User;

public interface AccessTokenIssuer {
  IssuedAccessToken issue(User user, Instant now);

  record IssuedAccessToken(String token, Instant expiresAt) {}
}
