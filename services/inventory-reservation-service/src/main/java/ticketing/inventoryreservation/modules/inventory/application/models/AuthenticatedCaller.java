package ticketing.inventoryreservation.modules.inventory.application.models;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Authenticated caller metadata propagated via application ports. */
public record AuthenticatedCaller(
    UUID userId,
    Set<String> roles,
    Instant tokenExpiresAt,
    Set<String> groups,
    UUID leaseCampaignId,
    String leaseScope) {
  public AuthenticatedCaller(UUID userId, Set<String> roles, Instant tokenExpiresAt) {
    this(userId, roles, tokenExpiresAt, Set.of(), null, null);
  }

  public AuthenticatedCaller(
      UUID userId, Set<String> roles, Instant tokenExpiresAt, Set<String> groups) {
    this(userId, roles, tokenExpiresAt, groups, null, null);
  }

  public AuthenticatedCaller {
    Objects.requireNonNull(userId, "userId required");
    roles = roles == null ? Set.of() : Set.copyOf(roles);
    groups = groups == null ? Set.of() : Set.copyOf(groups);
  }

  public boolean hasPrivilegedAccess() {
    return roles.contains("ORGANIZER_ADMIN") || roles.contains("INTERNAL_SERVICE");
  }
}
