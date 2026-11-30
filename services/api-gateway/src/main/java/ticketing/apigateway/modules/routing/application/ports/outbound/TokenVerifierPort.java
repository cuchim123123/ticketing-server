package ticketing.apigateway.modules.routing.application.ports.outbound;

import java.time.Instant;
import java.util.Optional;
import ticketing.apigateway.modules.routing.application.models.VerifiedActor;

public interface TokenVerifierPort {
  Optional<VerifiedActor> verify(String bearerToken, Instant now);
}
