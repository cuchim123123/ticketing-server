package ticketing.identity.modules.account.presentation.http.registeruser;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record RegisterUserResponse(
    UUID userId,
    String email,
    String displayName,
    Set<String> roles,
    long eligibilityVersion,
    String accessToken,
    String refreshToken,
    Instant expiresAt) {
  public RegisterUserResponse {
    roles = Set.copyOf(roles);
  }
}
