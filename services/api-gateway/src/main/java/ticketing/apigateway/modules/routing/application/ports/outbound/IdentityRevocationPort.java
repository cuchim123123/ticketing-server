package ticketing.apigateway.modules.routing.application.ports.outbound;

import java.time.Instant;
import java.util.UUID;

/** Checks whether a verified user or token eligibility version has been revoked. */
public interface IdentityRevocationPort {
  IdentityRevocationPort NOOP = (userId, eligibilityVersion, now) -> false;

  boolean isRevoked(UUID userId, long eligibilityVersion, Instant now);
}
