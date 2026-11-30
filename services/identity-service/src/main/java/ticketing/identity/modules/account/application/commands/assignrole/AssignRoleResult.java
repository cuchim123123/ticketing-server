package ticketing.identity.modules.account.application.commands.assignrole;

import java.util.Set;
import java.util.UUID;

public record AssignRoleResult(UUID userId, Set<String> roles, long eligibilityVersion) {
  public AssignRoleResult {
    roles = Set.copyOf(roles);
  }
}
