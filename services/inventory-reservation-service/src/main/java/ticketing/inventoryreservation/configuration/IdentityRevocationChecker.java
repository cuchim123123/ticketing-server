package ticketing.inventoryreservation.configuration;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

/** Read-only view over identity revocation state for HTTP/lease authentication filters. */
public interface IdentityRevocationChecker {
  boolean isUserRevoked(UUID userId, long eligibilityVersion, Instant now);

  Set<String> filterActiveGroups(UUID userId, Set<String> groups, Instant now);
}
