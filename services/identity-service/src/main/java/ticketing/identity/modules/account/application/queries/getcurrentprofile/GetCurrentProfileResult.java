package ticketing.identity.modules.account.application.queries.getcurrentprofile;

import java.util.Set;
import java.util.UUID;

public record GetCurrentProfileResult(
    UUID userId,
    String email,
    String displayName,
    String status,
    Set<String> roles,
    long eligibilityVersion) {
  public GetCurrentProfileResult {
    roles = Set.copyOf(roles);
  }
}
