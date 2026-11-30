package ticketing.identity.modules.account.presentation.http.getcurrentprofile;

import java.util.Set;
import java.util.UUID;

public record GetCurrentProfileResponse(
    UUID userId,
    String email,
    String displayName,
    String status,
    Set<String> roles,
    long eligibilityVersion) {
  public GetCurrentProfileResponse {
    roles = Set.copyOf(roles);
  }
}
