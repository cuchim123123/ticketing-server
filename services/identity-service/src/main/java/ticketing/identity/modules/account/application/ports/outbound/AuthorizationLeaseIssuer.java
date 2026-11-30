package ticketing.identity.modules.account.application.ports.outbound;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public interface AuthorizationLeaseIssuer {
  IssuedAuthorizationLease issueLease(
      UUID userId,
      long eligibilityVersion,
      Set<UUID> groupIds,
      UUID campaignId,
      String scope,
      Instant now);

  record IssuedAuthorizationLease(
      String leaseToken,
      String keyId,
      long eligibilityVersion,
      Instant issuedAt,
      Instant expiresAt) {}
}
