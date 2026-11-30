package ticketing.identity.modules.account.presentation.http.authenticateuser;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record AuthenticateUserResponse(
    UUID userId,
    String email,
    String displayName,
    Set<String> roles,
    long eligibilityVersion,
    String accessToken,
    String refreshToken,
    Instant expiresAt) {
  public AuthenticateUserResponse {
    roles = Set.copyOf(roles);
  }
}
