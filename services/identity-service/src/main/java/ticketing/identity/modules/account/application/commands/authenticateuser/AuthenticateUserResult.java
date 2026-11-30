package ticketing.identity.modules.account.application.commands.authenticateuser;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record AuthenticateUserResult(
    UUID userId,
    String email,
    String displayName,
    Set<String> roles,
    long eligibilityVersion,
    String accessToken,
    String refreshToken,
    Instant expiresAt) {
  public AuthenticateUserResult {
    roles = Set.copyOf(roles);
  }
}
