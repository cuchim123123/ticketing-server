package ticketing.apigateway.modules.routing.application.models;

import java.util.Set;
import java.util.UUID;

public record VerifiedActor(UUID userId, Set<String> roles, long eligibilityVersion) {
  public VerifiedActor {
    roles = roles == null ? Set.of() : Set.copyOf(roles);
  }

  public VerifiedActor(UUID userId, Set<String> roles) {
    this(userId, roles, 0L);
  }
}
