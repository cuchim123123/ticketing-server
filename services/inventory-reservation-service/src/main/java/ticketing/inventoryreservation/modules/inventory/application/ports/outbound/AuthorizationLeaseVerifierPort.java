package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.time.Instant;
import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.application.models.AuthenticatedCaller;

/** Verifies signed RS256 authorization lease tokens for reservation admissions. */
public interface AuthorizationLeaseVerifierPort {
  Optional<AuthenticatedCaller> verifyAuthorizationLease(String leaseToken, Instant now);
}
