package ticketing.identity.modules.account.application.commands.removerole;

import java.util.Set;
import java.util.UUID;

public record RemoveRoleResult(UUID userId, Set<String> roles, long eligibilityVersion) {
  public RemoveRoleResult {
    roles = Set.copyOf(roles);
  }
}
