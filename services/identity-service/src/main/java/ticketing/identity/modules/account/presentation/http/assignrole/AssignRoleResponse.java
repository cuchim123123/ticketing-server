package ticketing.identity.modules.account.presentation.http.assignrole;

import java.util.Set;
import java.util.UUID;

public record AssignRoleResponse(UUID userId, Set<String> roles, long eligibilityVersion) {
  public AssignRoleResponse {
    roles = Set.copyOf(roles);
  }
}
