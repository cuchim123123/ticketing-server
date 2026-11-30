package ticketing.identity.modules.account.presentation.http.removerole;

import java.util.Set;
import java.util.UUID;

public record RemoveRoleResponse(UUID userId, Set<String> roles, long eligibilityVersion) {
  public RemoveRoleResponse {
    roles = Set.copyOf(roles);
  }
}
