package ticketing.identity.modules.account.application.commands.registeruser;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record RegisterUserResult(
    UUID userId,
    String email,
    String displayName,
    Set<String> roles,
    long eligibilityVersion,
    String accessToken,
    String refreshToken,
    Instant expiresAt) {
  public RegisterUserResult {
    roles = Set.copyOf(roles);
  }
}
