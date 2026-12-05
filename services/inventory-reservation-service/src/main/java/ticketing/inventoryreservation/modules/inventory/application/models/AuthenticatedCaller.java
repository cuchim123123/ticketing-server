package ticketing.inventoryreservation.modules.inventory.application.models;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Authenticated caller metadata propagated via application ports. */
public record AuthenticatedCaller(UUID userId, Set<String> roles, Instant tokenExpiresAt) {
  public AuthenticatedCaller {
    Objects.requireNonNull(userId, "userId required");
    roles = roles == null ? Set.of() : Set.copyOf(roles);
  }

  public boolean hasPrivilegedAccess() {
    return roles.contains("ORGANIZER_ADMIN") || roles.contains("INTERNAL_SERVICE");
  }
}
