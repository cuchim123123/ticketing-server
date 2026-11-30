package ticketing.identity.modules.account.application.models;

import java.util.Set;
import java.util.UUID;

public record UserSummary(
    UUID userId,
    String email,
    String displayName,
    String status,
    Set<String> roles,
    long eligibilityVersion) {
  public UserSummary {
    roles = Set.copyOf(roles);
  }
}
