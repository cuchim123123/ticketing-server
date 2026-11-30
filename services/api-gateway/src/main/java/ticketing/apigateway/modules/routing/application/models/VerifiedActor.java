package ticketing.apigateway.modules.routing.application.models;

import java.util.Set;
import java.util.UUID;

public record VerifiedActor(UUID userId, Set<String> roles) {
  public VerifiedActor {
    roles = Set.copyOf(roles);
  }
}
